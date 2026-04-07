import sharp from "sharp";

export type Effect = "edge" | "grayscale" | "blur" | "invert";

export async function processFrame(
  jpegBuffer: Buffer,
  effect: Effect
): Promise<Buffer> {
  switch (effect) {
    case "grayscale":
      return sharp(jpegBuffer).grayscale().jpeg({ quality: 80 }).toBuffer();

    case "blur":
      return sharp(jpegBuffer).blur(7.5).jpeg({ quality: 80 }).toBuffer();

    case "invert":
      return sharp(jpegBuffer).negate().jpeg({ quality: 80 }).toBuffer();

    case "edge":
      return sharp(jpegBuffer)
        .grayscale()
        .convolve({
          width: 3,
          height: 3,
          kernel: [-1, -1, -1, -1, 8, -1, -1, -1, -1],
        })
        .jpeg({ quality: 80 })
        .toBuffer();

    default:
      return sharp(jpegBuffer)
        .grayscale()
        .convolve({
          width: 3,
          height: 3,
          kernel: [-1, -1, -1, -1, 8, -1, -1, -1, -1],
        })
        .jpeg({ quality: 80 })
        .toBuffer();
  }
}
