import { useEffect, useRef, useState } from "react";
import { animateKeystoneMark } from "./keystone-mark";

/** The terracotta keystone arch emblem, animated on canvas with SVG fallback. */
export function KeystoneMark() {
  const canvas = useRef<HTMLCanvasElement>(null);
  const [plain, setPlain] = useState(false);

  useEffect(() => {
    const element = canvas.current;
    const ctx = element?.getContext("2d");
    if (!element || !ctx) {
      setPlain(true);
      return;
    }
    return animateKeystoneMark(element, ctx);
  }, []);

  if (plain) {
    return <img src="/keystonedb.svg" width="74" height="74" alt="" aria-hidden="true" />;
  }
  return <canvas ref={canvas} width="74" height="74" title="Click to trigger a B-link split" />;
}
