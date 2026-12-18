export type Box = [x0: number, y0: number, x1: number, y1: number];
export type Point = [x: number, y: number];

/** A location as fractions of the frame: x grows right, y grows down, both in [0, 1]. */
export interface Where {
  point: Point | null;
  box: Box | null;
}

/** The box in pixels of a `width` x `height` image. */
export function boxPixels(where: Where | null, width: number, height: number): Box | null {
  if (!where?.box) return null;
  const [x0, y0, x1, y1] = where.box;
  return [
    Math.round(x0 * width),
    Math.round(y0 * height),
    Math.round(x1 * width),
    Math.round(y1 * height),
  ];
}

/** The point in pixels of a `width` x `height` image. */
export function pointPixels(where: Where | null, width: number, height: number): Point | null {
  if (!where?.point) return null;
  return [Math.round(where.point[0] * width), Math.round(where.point[1] * height)];
}
