import { decompressLz4Raw } from 'hyparquet-compressors';

// hyparquet-compressors gives zeros for the bytes that a block lacks, and drops
// those past the end of the page, so the length of each block is checked first.
// Its decompressLz4 is not used: it takes some pages of one block for frames,
// and does not read a frame of several blocks.

// A page in LZ4_RAW: one block.
export function lz4Raw(page: Uint8Array, length: number): Uint8Array {
  refuseOtherLength(blockLength(page), length);
  return decompressLz4Raw(page, length);
}

// A page in LZ4: the frames of Hadoop, or one block, as other old writers put it.
export function lz4(page: Uint8Array, length: number): Uint8Array {
  const blocks = blocksInFrames(page, length);
  if (blocks === undefined) return lz4Raw(page, length);
  refuseOtherLength(
    blocks.reduce((total, block) => total + block.length, 0),
    length,
  );
  const output = new Uint8Array(length);
  let at = 0;
  for (const block of blocks) {
    output.set(decompressLz4Raw(block.bytes, block.length), at);
    at += block.length;
  }
  return output;
}

function refuseOtherLength(actual: number, expected: number): void {
  if (actual !== expected)
    throw new Error(
      `the LZ4 page holds ${actual} bytes, and its header says ${expected}`,
    );
}

interface Block {
  readonly bytes: Uint8Array;
  // The number of bytes that it gives.
  readonly length: number;
}

// The blocks in the frames of Hadoop. A frame is the number of bytes that it
// gives, and then blocks that give them, each after its own length: several for
// a write that is larger than the buffer of Hadoop's BlockCompressorStream.
// Undefined for a page that is not such frames, or whose frames give more than
// its length.
// A block that gives no bytes is left out: a damaged page can hold millions.
function blocksInFrames(page: Uint8Array, length: number): Block[] | undefined {
  const view = new DataView(page.buffer, page.byteOffset, page.byteLength);
  const blocks: Block[] = [];
  let at = 0;
  let left = length;
  while (at < page.length) {
    if (page.length - at < 4) return undefined;
    let missing = view.getUint32(at);
    if (missing > left) return undefined;
    left -= missing;
    at += 4;
    // Hadoop's stream writes a page of no bytes as a frame of no blocks.
    if (missing === 0 && at === page.length) break;
    do {
      if (page.length - at < 4) return undefined;
      const start = at + 4;
      at = start + view.getUint32(at);
      if (at > page.length) return undefined;
      const bytes = page.subarray(start, at);
      const given = blockLength(bytes);
      if (Number.isNaN(given) || given > missing) return undefined;
      if (given > 0) blocks.push({ bytes, length: given });
      missing -= given;
    } while (missing > 0);
  }
  return blocks;
}

// The number of bytes that a block gives, from the lengths of its literals and
// matches: https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md
// NaN for a block that ends inside a sequence.
function blockLength(block: Uint8Array): number {
  let at = 0;
  let length = 0;
  const byte = () => block[at++] ?? NaN;
  const run = (nibble: number) => {
    let total = nibble;
    let more = nibble === 15 ? 255 : 0;
    while (more === 255) {
      more = byte();
      total += more;
    }
    return total;
  };
  while (at < block.length) {
    const token = byte();
    const literals = run(token >> 4);
    at += literals;
    length += literals;
    // The last sequence has no match.
    if (at === block.length) return length;
    at += 2;
    length += run(token & 15) + 4;
  }
  return at === block.length ? length : NaN;
}
