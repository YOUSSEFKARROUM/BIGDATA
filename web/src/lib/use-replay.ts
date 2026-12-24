import { animate, type AnimationPlaybackControls, type MotionValue, useMotionValue, useReducedMotion } from "motion/react";
import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react";
import { type Track, trackBounds } from "./traffic";

const REPLAY_S = 8;

export interface Replay {
  bounds: [number, number] | null;
  /** Valeur animée, pas un état : seuls les composants qui la lisent sont redessinés à chaque image. */
  time: MotionValue<number>;
  playing: boolean;
  toggle: () => void;
  seek: (time: number) => void;
}

/** Lit l'instant du rejeu dans le composant qui en a besoin. */
export function useReplayTime(time: MotionValue<number>): number {
  return useSyncExternalStore(useCallback((notify) => time.on("change", notify), [time]), () => time.get());
}

/** Rejoue un trajet en quelques secondes. Le curseur reprend la main à tout moment. */
export function useReplay(tracks: Track[] | null): Replay {
  const bounds = tracks ? trackBounds(tracks) : null;
  const [start, end] = bounds ?? [0, 0];
  const time = useMotionValue(0);
  const [playing, setPlaying] = useState(false);
  const controls = useRef<AnimationPlaybackControls | null>(null);
  const reduced = useReducedMotion();

  const stop = useCallback(() => {
    controls.current?.stop();
    controls.current = null;
    setPlaying(false);
  }, []);

  useEffect(() => {
    stop();
    time.set(end);
    return stop;
  }, [end, start, stop, time]);

  const seek = useCallback((next: number) => {
    stop();
    time.set(next);
  }, [stop, time]);

  const toggle = useCallback(() => {
    if (playing) return stop();
    if (reduced) return time.set(time.get() >= end ? start : end);      // mouvement réduit : début ou fin, sans défilement
    const from = time.get() >= end ? start : time.get();
    setPlaying(true);
    time.set(from);
    controls.current = animate(time, end, {
      duration: Math.max(0.5, (REPLAY_S * (end - from)) / (end - start)), ease: "linear", onComplete: () => setPlaying(false),
    });
  }, [playing, stop, reduced, time, end, start]);

  return { bounds, time, playing, toggle, seek };
}
