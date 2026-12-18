export type Box = [x0: number, y0: number, x1: number, y1: number];
export type Point = [x: number, y: number];

/** A location as fractions of the frame: x grows right, y grows down, both in [0, 1]. */
export interface Where {
  point: Point | null;
  box: Box | null;
}
