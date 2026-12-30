import "./style.css";

import {
    Observable,
    catchError,
    filter,
    fromEvent,
    interval,
    map,
    scan,
    startWith,
    switchMap,
    take,
    withLatestFrom,
    merge,
    of,
    shareReplay,
    Subject,
    concat,
    combineLatest,
    timer,
} from "rxjs";
import { fromFetch } from "rxjs/fetch";

/** Constants */

const Viewport = {
    CANVAS_WIDTH: 600,
    CANVAS_HEIGHT: 400,
} as const;

const Birb = {
    WIDTH: 42,
    HEIGHT: 30,
} as const;

const Constants = {
    PIPE_WIDTH: 50,
    TICK_RATE_MS: 16, // Implement smooth animation
    SEED: 1234,
    PIPE_SPEED: 3,
} as const;

const Physics = {
    GRAVITY: 0.3,
    FLAP_STRENGTH: -3.5, // Move vertically upwards
    BIRB_X: Viewport.CANVAS_WIDTH * 0.3, // x position of birb
} as const;

// User Input
type Key = "Space" | "KeyR" | "KeyS" | "KeyP";

// State Processing

/* An array of structured objects retrieved from csv raw contents */
type PipeDef = {
    gap_y: number;
    gap_height: number;
    time: number;
};
/* Represents a pipe obstacle */
type Pipe = Readonly<{
    id: number;
    x: number;
    gapY: number;
    gapHeight: number;
    passed: boolean; // has the bird passed through the pipe
}>;
/* Reference: Claude.ai -> create type id to handle collision types
 *
 * Represents a collision of any type
 */
type CollisionResult = Readonly<{
    occurred: boolean;
    type: "top" | "bottom" | "pipe-top" | "pipe-bottom" | null;
    bounceVel: number;
}>;

// Game States

/* Tracks entire progress of the game */
type State = Readonly<{
    gameStart: boolean;
    gameEnd: boolean;
    birbY: number;
    birbYVel: number;
    lives: number;
    scores: number;
    elapsedTime: number;
    currentPipes: ReadonlyArray<Pipe>;
    nextPipeId: number;
    gameLoop: number; // Track game loop
    tickCount: number; // Add tick counter for ghost synchronization
}>;

/* Initial state in the beginning of the game */
const initialState: State = {
    gameStart: false,
    gameEnd: false,
    birbY: Viewport.CANVAS_HEIGHT / 2, // vertical center
    birbYVel: 0,
    lives: 3,
    scores: 0,
    elapsedTime: 0,
    currentPipes: [], // store multiple pipes at the same time
    nextPipeId: 0,
    gameLoop: 1,
    tickCount: 0,
};

// Data Handling

/**
 * Reference: FIT2102 Week 4 Applied
 *
 * RNG Implementation - Pure functional random number generation
 * Created to generate random number for bounce velocity
 */
abstract class RNG {
    private static m = 0x80000000;
    private static a = 1103515245;
    private static c = 12345;

    public static hash = (seed: number): number =>
        (RNG.a * seed + RNG.c) % RNG.m;

    public static scale = (hash: number): number =>
        4 + (hash / (RNG.m - 1)) * 4; // range from [4, 8]
}

/**
 * Reference: FIT2102 Week 4 Applied
 *
 * Creates a stream of random numbers from a source observable
 * Pure functional approach to random number generation
 *
 * Converts values in a stream to random numbers in the range [4, 8]
 */
export const createRngStreamFromSource =
    <T>(source$: Observable<T>) =>
    (seed: number = 0): Observable<number> =>
        source$.pipe(
            scan(currentSeed => RNG.hash(currentSeed), seed),
            map(nextSeed => RNG.scale(nextSeed)),
        );

/**
 * Pure function that parses CSV Data into pipe definitions
 * to abstract pipe data.
 *
 * @param csvContents Raw data from CSV
 * @returns PipeDef[]
 */
const parsePipeData = (csvContents: string): PipeDef[] =>
    csvContents
        .trim()
        .split("\n")
        .slice(1) // skip header
        .map((line): PipeDef => {
            const [gap_y, gap_height, time] = line.split(",").map(Number);
            return { gap_y, gap_height, time };
        });

// Collision Handling

/**
 * Pure function that determine collisions of the birb with canvas boundaries.
 * Add necessary bounce velocity on the birb when boundary collision occurs.
 * This function returns a new CollisionResult object that will be used by
 * another pure function to make necessary updates.
 *
 * @param birbY Birb y position
 * @param rngValue Random number generated
 * @returns CollisionResult
 */
const checkBoundaryCollision = (
    birbY: number,
    rngValue: number,
): CollisionResult => {
    // Collision with top edge
    if (birbY < 0) {
        return {
            occurred: true,
            type: "top",
            bounceVel: rngValue,
        };
    }
    // Collision with bottom edge
    if (birbY > Viewport.CANVAS_HEIGHT - Birb.HEIGHT) {
        return {
            occurred: true,
            type: "bottom",
            bounceVel: -rngValue,
        };
    }
    // No collision with boundaries
    return {
        occurred: false,
        type: null,
        bounceVel: 0,
    };
};

/**
 * Pure function that determines the collisions of the birb with
 * the pipe obstacle. Add necessary bounce velocity on the birb
 * when collision occurs. This function returns a new Collision
 * Result object that will be used by another pure function to
 * make necessary updates.
 *
 * @param birbY Birb y position
 * @param pipe Pipe obstacle
 * @param rngValue Random number generated
 * @returns CollisionResult object
 */
const checkPipeCollision = (
    birbY: number,
    pipe: Pipe,
    rngValue: number,
): CollisionResult => {
    // svg canvas (0, 0) at the top left

    // Birb Boundary Details
    const birbBounds = {
        left: Physics.BIRB_X,
        right: Physics.BIRB_X + Birb.WIDTH,
        top: birbY,
        bottom: birbY + Birb.HEIGHT,
    };
    // Pipe Boundary Details
    const pipeBounds = {
        left: pipe.x,
        right: pipe.x + Constants.PIPE_WIDTH,
    };
    // Pipe Gap Details
    const pipeGap = {
        top: pipe.gapY - pipe.gapHeight / 2,
        bottom: pipe.gapY + pipe.gapHeight / 2,
    };

    // Check horizontal overlap of birb with pipe
    const horizontalOverlap =
        birbBounds.left < pipeBounds.right &&
        birbBounds.right > pipeBounds.left;

    // Check vertical collision of birb with pipe top or bottom
    const hitGapTop = horizontalOverlap && birbBounds.top < pipeGap.top;
    const hitGapBottom =
        horizontalOverlap && birbBounds.bottom > pipeGap.bottom;

    // Calculate bounce velocity based on collision type
    const calculateBounceVel = (collisionType: "pipe-top" | "pipe-bottom") => {
        return collisionType === "pipe-top"
            ? rngValue // bounce down
            : -rngValue; // bounce up
    };

    // Return collision result object
    return {
        occurred: hitGapTop || hitGapBottom,
        type: hitGapTop ? "pipe-top" : hitGapBottom ? "pipe-bottom" : null,
        bounceVel:
            hitGapTop || hitGapBottom
                ? calculateBounceVel(hitGapTop ? "pipe-top" : "pipe-bottom")
                : 0,
    };
};

/**
 * Pure function that determines the first collision of the birb
 * with the boundaries or pipe obstacles. No side effects produced
 * because it is not mutating any external state.
 *
 * @param birbY Birb y position
 * @param currentPipes All pipe obstacles
 * @param rngValue Random number generated
 * @returns CollisionResult object
 */
const findFirstCollision = (
    birbY: number,
    currentPipes: ReadonlyArray<Pipe>,
    rngValue: number,
): CollisionResult => {
    // Check boundary collision
    const boundaryCollision = checkBoundaryCollision(birbY, rngValue);
    if (boundaryCollision.occurred) return boundaryCollision;

    // Check pipe collisions
    return (
        currentPipes
            .map(pipe => checkPipeCollision(birbY, pipe, rngValue))
            .find(collision => collision.occurred) || {
            occurred: false,
            type: null,
            bounceVel: 0,
        }
    );
};

// Game Logic

/**
 * Reference:
 * Claude.ai -> Solving issue of bird going beyond boundaries (clampedY)
 *
 * A pure function that updates birb according to Physics.
 * Birb move vertically upwards when flaps and constantly falls due to gravity.
 * The birb bounces off and loses one live when colliding with boundaries and
 * pipe obstacles. This function contains no side effects as it returns a new
 * updated state instead of mutating it.
 *
 * @param s Current game state
 * @param flap Flap status of birb
 * @param rngValue Random number generated
 * @returns 'birbY', 'birbYVel', 'lives' & 'gameStart' of current game state
 */
const updateBirbPhysics = (
    s: State,
    flap: boolean,
    rngValue: number,
): Pick<State, "birbY" | "birbYVel" | "lives" | "gameStart"> => {
    // Check game start -> start flap? false | true => true
    const gameStart = s.gameStart || flap;

    // Update birb velocity based on flap status
    const newVel = flap ? Physics.FLAP_STRENGTH : s.birbYVel + Physics.GRAVITY;

    // Update birb position based on velocity
    const newY = s.birbY + newVel;

    // Check first collsion
    const collisionCheckers = findFirstCollision(
        newY,
        s.currentPipes,
        rngValue,
    );
    if (collisionCheckers.occurred) {
        // Prevent birb going beyond canvas boundaries
        const clampedY = Math.max(
            0,
            Math.min(Viewport.CANVAS_HEIGHT - Birb.HEIGHT, newY),
        );

        return {
            birbY: clampedY,
            birbYVel: collisionCheckers.bounceVel,
            lives: s.lives - 1,
            gameStart,
        };
    }

    // No collision
    return { birbY: newY, birbYVel: newVel, lives: s.lives, gameStart };
};

/**
 * Pure function that reads from pipe definitions (structured pipe data
 * from csv) to retrieve next pipes to spawn. The visible pipes that
 * moves out from the canvas will be removed to add in new pipes that
 * will be visible on the screen based on the elapsed time of the game.
 * This function does not mutate any data, but only takes in arguments
 * from the previous tick to produce new updated object.
 *
 * @param currentPipes Existing pipes in game
 * @param pipeData Pipe definitions
 * @param elapsedTime Game clock
 * @param nextPipeId Next pipe to spawn
 * @param gameStart Game status
 * @returns object of pipes and nextId of pipe
 */
const spawnNewPipes = (
    currentPipes: ReadonlyArray<Pipe>,
    pipeData: ReadonlyArray<PipeDef>,
    elapsedTime: number,
    nextPipeId: number,
    gameStart: boolean,
): { currentPipes: ReadonlyArray<Pipe>; nextId: number } => {
    // Only return next pipe to spawn when game is started
    // and consists pipes yet to spawn
    if (!gameStart || pipeData.length === 0) {
        return { currentPipes: currentPipes, nextId: nextPipeId };
    }

    // Keeps only active pipes on screen
    const visiblePipes = currentPipes.filter(
        pipe => pipe.x + Constants.PIPE_WIDTH > 0,
    );

    // Takes only pipes where spawn time arrive
    const newPipesToSpawn = pipeData
        .slice(nextPipeId)
        .filter(pipeDef => pipeDef.time <= elapsedTime);

    // Transform pipeDef to a new Pipe Object
    const newPipes: Pipe[] = newPipesToSpawn.map(
        (pipeDef, index): Pipe => ({
            id: nextPipeId + index,
            x: Viewport.CANVAS_WIDTH,
            gapY: pipeDef.gap_y * Viewport.CANVAS_HEIGHT,
            gapHeight: pipeDef.gap_height * Viewport.CANVAS_HEIGHT,
            passed: false,
        }),
    );

    // Combine visible pipes with new pipes and return
    return {
        currentPipes: [...visiblePipes, ...newPipes],
        nextId: nextPipeId + newPipes.length,
    };
};

/**
 * Pure function that update pipes throughout the game.
 * When the game is started, move pipes leftward with specified speed
 * and increase the score of the birb if the pipe is successfully passed.
 * The current active pipes and score will be updated every tick and
 * returned without render the DOM.
 *
 * @param currentPipes Existing pipes in game
 * @param gameStart Game status
 * @param pipeSpeedFactor Speed of pipe for slow motion
 * @returns object of pipes and nextId of pipe
 */
const updatePipes = (
    currentPipes: ReadonlyArray<Pipe>,
    gameStart: boolean,
    pipeSpeedFactor: number,
): { currentPipes: ReadonlyArray<Pipe>; scoreUpdate: number } => {
    // Return initial states if game is not started
    if (!gameStart) {
        return { currentPipes, scoreUpdate: 0 };
    }

    // Move pipes horizontally and update score if pipe is passed
    const result = currentPipes.reduce(
        (acc, pipe) => {
            const movePipe = {
                ...pipe,
                x: pipe.x - Constants.PIPE_SPEED * pipeSpeedFactor,
            };

            const didPass =
                !pipe.passed &&
                movePipe.x + Constants.PIPE_WIDTH < Physics.BIRB_X;

            const updatedPipes = didPass
                ? { ...movePipe, passed: true }
                : movePipe;

            return {
                currentPipes: [...acc.currentPipes, updatedPipes],
                scoreUpdate: acc.scoreUpdate + (didPass ? 1 : 0),
            };
        },
        { currentPipes: [] as Pipe[], scoreUpdate: 0 },
    );

    // Return only active pipes and updated score
    return {
        currentPipes: result.currentPipes.filter(
            pipe => pipe.x + Constants.PIPE_WIDTH > 0,
        ),
        scoreUpdate: result.scoreUpdate,
    };
};

/**
 * Pure function that checks if the game has ended.
 * The game will only ends when all pipes have been spawned and
 * passed and no active pipes on the canvas. No mutation of global
 * variables as this function only returns boolean state.
 *
 * @param lives Birb lives
 * @param pipeData Pipe definitions
 * @param currentPipes Existing pipes in game
 * @param elapsedTime Game clock
 * @param gameStart Game status
 * @returns true when game ends
 *          false when game not end
 */
const checkGameEnd = (
    lives: number,
    pipeData: ReadonlyArray<PipeDef>,
    currentPipes: ReadonlyArray<Pipe>,
    elapsedTime: number,
    gameStart: boolean,
): boolean => {
    // Only ends game when birb lives is 0
    if (!gameStart || lives <= 0) return lives <= 0;

    // Check if all pipes have been spawned
    const allPipesSpawned = pipeData.every(
        PipeDef => PipeDef.time <= elapsedTime,
    );

    // Check if all pipes have been passed
    const allPipesPassed = currentPipes.every(
        pipe => pipe.passed || pipe.x + Constants.PIPE_WIDTH < Physics.BIRB_X,
    );

    return allPipesSpawned && allPipesPassed && currentPipes.length === 0;
};

// Ghost Management

/**
 * Reference: https://rxjs.dev/guide/subject
 *
 * An observable that records all ghostY positions of each ghost birb in
 * one gameplay. The use of observable handles these recorded positions
 * over time, tick by tick.
 */
const pathHistory$ = new Subject<ReadonlyArray<number>>();

/**
 * An observable that accumulates all pathHistory$ from every completed game
 * and combine with current game state for synchronisation.
 */
const allPathHistory$ = pathHistory$.pipe(
    scan(
        (allPaths: ReadonlyArray<ReadonlyArray<number>>, newPath) => [
            ...allPaths,
            newPath,
        ],
        [],
    ),
    startWith([]),
    shareReplay({ bufferSize: 1, refCount: true }),
);

// Game Structure

/**
 * A pure function that updates the state by proceeding with
 * one time step, and return a new updated state.
 *
 * @param s Current state
 * @param flap Flap status of birb
 * @param pipeData Pipe definitions
 * @param rngValue Random number generated
 * @param pipeSpeedFactor Speed of pipe for slow motion
 * @returns Updated state
 */
const tick = (
    s: State,
    flap: boolean,
    pipeData: PipeDef[],
    rngValue: number,
    pipeSpeedFactor: number,
): State => {
    if (s.gameEnd) return s;

    // Track elapsed time of the game
    const newElapsedTime =
        s.elapsedTime + (Constants.TICK_RATE_MS / 1000) * pipeSpeedFactor;

    // Birb update
    const birbUpdate = updateBirbPhysics(s, flap, rngValue);
    // Increment tick count when game is active
    const newTickCount = birbUpdate.gameStart ? s.tickCount + 1 : s.tickCount;

    // Spawn new pipes on canvas
    const { currentPipes: newPipes, nextId } = spawnNewPipes(
        s.currentPipes,
        pipeData,
        newElapsedTime,
        s.nextPipeId,
        birbUpdate.gameStart,
    );

    // Pipes update
    const { currentPipes: updatedPipes, scoreUpdate } = updatePipes(
        newPipes,
        birbUpdate.gameStart,
        pipeSpeedFactor,
    );

    // Check gameEnd
    const gameEnd = checkGameEnd(
        birbUpdate.lives,
        pipeData,
        updatedPipes,
        newElapsedTime,
        birbUpdate.gameStart,
    );

    // Return new state after one tick
    return {
        ...s,
        ...birbUpdate,
        gameEnd,
        currentPipes: updatedPipes,
        scores: s.scores + scoreUpdate,
        elapsedTime: newElapsedTime,
        nextPipeId: nextId,
        tickCount: newTickCount,
    };
};

// Helper Function for Object Drawing

/**
 * Pure function that creates birb object for display.
 * @param s Current state
 */
const createBirbProps = (s: State) => ({
    href: "assets/birb.png",
    x: `${Physics.BIRB_X}`,
    y: `${s.birbY}`,
    width: `${Birb.WIDTH}`,
    height: `${Birb.HEIGHT}`,
});

/** Reference: ChatGPT -> filter on hue rotation
 *
 * Pure function that creates ghost birb object for display.
 * @param ghostId Unique ghostId of each ghost
 * @param ghostY y position of ghost
 */
const createGhostBirbProps = (ghostId: number, ghostY: number) => ({
    href: "assets/birb.png",
    x: `${Physics.BIRB_X}`,
    y: `${ghostY}`,
    width: `${Birb.WIDTH}`,
    height: `${Birb.HEIGHT}`,
    opacity: "0.4",
    filter: `hue-rotate(${ghostId * 60}deg) brightness(0.8)`,
});

/** Reference:
 * ChatGPT -> How to display pipe object with different height
 *
 * Pure function that creates pipe objects for display.
 * @param pipe Pipe to spawn
 */
const createPipeProps = (pipe: Pipe) => ({
    top: {
        id: `pipe-top-${pipe.id}`,
        x: `${pipe.x}`,
        y: "0",
        width: `${Constants.PIPE_WIDTH}`,
        height: `${pipe.gapY - pipe.gapHeight / 2}`,
        fill: "green",
    },
    bottom: {
        id: `pipe-bottom-${pipe.id}`,
        x: `${pipe.x}`,
        y: `${pipe.gapY + pipe.gapHeight / 2}`,
        width: `${Constants.PIPE_WIDTH}`,
        height: `${Viewport.CANVAS_HEIGHT - (pipe.gapY + pipe.gapHeight / 2)}`,
        fill: "green",
    },
});

// Rendering (Side Effects)

/**
 * Brings an SVG element to the foreground.
 * @param elem SVG element to bring to the foreground
 */
const bringToForeground = (elem: SVGElement): void => {
    elem.parentNode?.appendChild(elem);
};

/**
 * Displays a SVG element on the canvas. Brings to foreground.
 * @param elem SVG element to display
 */
const show = (elem: SVGElement): void => {
    elem.setAttribute("visibility", "visible");
    bringToForeground(elem);
};

/**
 * Hides a SVG element on the canvas.
 * @param elem SVG element to hide
 */
const hide = (elem: SVGElement): void => {
    elem.setAttribute("visibility", "hidden");
};

/**
 * Creates an SVG element with the given properties.
 *
 * See https://developer.mozilla.org/en-US/docs/Web/SVG/Element for valid
 * element names and properties.
 *
 * @param namespace Namespace of the SVG element
 * @param name SVGElement name
 * @param props Properties to set on the SVG element
 * @returns SVG element
 */
const createSvgElement = (
    namespace: string | null,
    name: string,
    props: Record<string, string> = {},
): SVGElement => {
    const elem = document.createElementNS(namespace, name) as SVGElement;
    Object.entries(props).forEach(([k, v]) => elem.setAttribute(k, v));
    return elem;
};

/**
 * Renders the entire game into SVG. Produces side effects as render
 * mutates the DOM to change the structure and contents of the HTML or
 * SVG elements that are already rendered in the page.
 *
 * @returns An impure function that renders the current state to SVG that
 *          changes every tick.
 *          @param s Current state
 *          @param ghostPaths All paths of previous runs
 */
const render = (): ((
    s: State,
    ghostPaths: ReadonlyArray<ReadonlyArray<number>>,
) => void) => {
    // Canvas elements
    const gameOver = document.querySelector("#gameOver") as SVGElement;
    const container = document.querySelector("#main") as HTMLElement;

    // Text fields
    const livesText = document.querySelector("#livesText") as HTMLElement;
    const scoreText = document.querySelector("#scoreText") as HTMLElement;

    const svg = document.querySelector("#svgCanvas") as SVGSVGElement;

    svg.setAttribute(
        "viewBox",
        `0 0 ${Viewport.CANVAS_WIDTH} ${Viewport.CANVAS_HEIGHT}`,
    );

    /** Reference:
     * ChatGPT -> How to handle changing states of objects in SVG,
     *            particularly, the 'svg.querySelectorAll'.
     *
     * An impure function that renders the current state to the canvas
     * by mutating the DOM.
     * In MVC terms, this updates the View using the Model.
     *
     * @param s Current state
     * @param ghostPaths All paths of previous runs
     */
    return (s: State, ghostPaths: ReadonlyArray<ReadonlyArray<number>>) => {
        if (!svg) return;

        // Remove all game objects of previous ticks to draw updated objects
        svg.querySelectorAll(".birb, .pipe, .ghost-birb").forEach(element =>
            element.remove(),
        );

        // Draw ghost birbs of all previous runs
        if (s.gameStart && ghostPaths.length > 0) {
            ghostPaths.forEach((path, ghostId) => {
                const ghostY =
                    s.tickCount < path.length ? path[s.tickCount] : null;

                const ghostImg = createSvgElement(svg.namespaceURI, "image", {
                    ...createGhostBirbProps(ghostId, ghostY ?? 0),
                    class: `ghost-birb ghost-${ghostId}`,
                });

                ghostY !== null ? show(ghostImg) : hide(ghostImg);
                svg.appendChild(ghostImg);
            });
        }

        // Draw current birb
        const birbImg = createSvgElement(svg.namespaceURI, "image", {
            ...createBirbProps(s),
            class: "birb",
        });
        svg.appendChild(birbImg);

        // Draw pipes
        s.currentPipes.forEach(pipe => {
            const { top, bottom } = createPipeProps(pipe);

            const pipeTop = createSvgElement(svg.namespaceURI, "rect", {
                ...top,
                class: "pipe",
            });

            const pipeBottom = createSvgElement(svg.namespaceURI, "rect", {
                ...bottom,
                class: "pipe",
            });

            svg.appendChild(pipeTop);
            svg.appendChild(pipeBottom);
        });

        // Update UI text
        if (livesText) livesText.textContent = `Lives: ${s.lives}`;
        if (scoreText) scoreText.textContent = `Score: ${s.scores}`;

        // Handle game over
        if (gameOver) {
            gameOver.setAttribute(
                "visibility",
                s.gameEnd ? (bringToForeground(gameOver), "visible") : "hidden",
            );
        }
    };
};

// User keypresses

/** Reference: FIT2102 Week 4 Applied
 *
 * Listens to Key R to restart game.
 */
const restart$ = fromEvent<KeyboardEvent>(document, "keydown").pipe(
    filter(({ code }) => code === "KeyR"),
);

/* Listens to Key P to pause or resume game. */
const pause$ = fromEvent<KeyboardEvent>(document, "keydown").pipe(
    filter(({ code }) => code === "KeyP"),
    scan(paused => !paused, false), // toggle true/false
    startWith(false),
    shareReplay(1), // replay latest value to all subscribers
);

/* Listens to Key S to start slow motion. */
const slowMotion$ = fromEvent<KeyboardEvent>(document, "keydown").pipe(
    filter(({ code }) => code === "KeyS"),
    switchMap(() =>
        concat(
            of(0.5), // slow down by half speed
            timer(3000).pipe(map(() => 1)), // Back to normal speed after 3s
        ),
    ),
    startWith(1),
    shareReplay({ bufferSize: 1, refCount: true }),
);

// Game State

/** Reference:
 * ChatGPT -> Pushing new values to the existing Subject pathHistory$
 *            How to handle pause in merged tick$ and flap$
 *
 * An observable that creates a stream game state over time with updated
 * game logic including ticks, birb flaps, pause/resume and restarts
 * of the game. Consists some parts that are impure as it takes in
 * KeyBoardEvents and interval. Updating pathHistory$ with new ghostPath
 * also produces side effects as it mutates the external observable.
 *
 * @param csvContents Raw csv contents for pipes
 * @returns An observable that emits the current game state
 */
export const state$ = (csvContents: string): Observable<State> => {
    // Parse CSV contents
    const pipeData: PipeDef[] = parsePipeData(csvContents);

    // Flap birb
    const flap$ = fromEvent<KeyboardEvent>(document, "keypress").pipe(
        filter(({ code }) => code === "Space"),
    );

    const tick$ = interval(Constants.TICK_RATE_MS);
    const rng$ = createRngStreamFromSource(tick$)(Constants.SEED);

    // Merge tick$ and flap$ into a single stream of actions controlled
    // by pause and resume
    const actions$ = merge(
        tick$.pipe(
            withLatestFrom(pause$),
            filter(([_, paused]) => !paused), // allow tick if not paused
            map(() => ({ type: "tick" as const })),
        ),
        flap$.pipe(
            withLatestFrom(pause$),
            filter(([_, paused]) => !paused), // prevent flaps while paused
            map(() => ({ type: "flap" as const })),
        ),
    );

    // Returns the current game state over time
    return restart$.pipe(
        startWith(null),
        switchMap(() =>
            actions$.pipe(
                withLatestFrom(rng$, slowMotion$),
                scan(
                    (
                        acc: { state: State; ghostPath: number[] },
                        [action, rngValue, pipeSpeedFactor],
                    ) => {
                        const newState = tick(
                            acc.state,
                            action.type === "flap",
                            pipeData,
                            rngValue,
                            pipeSpeedFactor,
                        );

                        // Accumulate ghost positions if the game has started
                        const newGhostPath = newState.gameStart
                            ? [...acc.ghostPath, newState.birbY]
                            : acc.ghostPath;

                        // When game ends, push accumulated path to pathHistory$
                        if (
                            newState.gameEnd &&
                            !acc.state.gameEnd &&
                            newGhostPath.length > 0
                        ) {
                            // Record path for latest run
                            // Impure as it mutates the global pathHistory$
                            pathHistory$.next(newGhostPath);
                        }

                        return { state: newState, ghostPath: newGhostPath };
                    },
                    { state: initialState, ghostPath: [] },
                ),
                map(acc => acc.state), // only emit the game state
            ),
        ),
    );
};

// The following simply runs your main function on window load.  Make sure to leave it in place.
// You should not need to change this, beware if you are.
if (typeof window !== "undefined") {
    const { protocol, hostname, port } = new URL(import.meta.url);
    const baseUrl = `${protocol}//${hostname}${port ? `:${port}` : ""}`;
    const csvUrl = `${baseUrl}/assets/map.csv`;

    // Get the file from URL
    const csv$ = fromFetch(csvUrl).pipe(
        switchMap(response => {
            if (response.ok) {
                return response.text();
            } else {
                throw new Error(`Fetch error: ${response.status}`);
            }
        }),
        catchError(err => {
            console.error("Error fetching the CSV file:", err);
            throw err;
        }),
    );

    // Observable: wait for first user click
    const click$ = fromEvent(document.body, "mousedown").pipe(take(1));

    csv$.pipe(
        switchMap(contents =>
            // On click - start the game
            click$.pipe(
                switchMap(() =>
                    // synchronises current birb and ghost birbs
                    combineLatest([state$(contents), allPathHistory$]),
                ),
            ),
        ),
    ).subscribe(([state, ghostPaths]) => render()(state, ghostPaths));
}
