import type { Format, Json } from '@zukhruf/checkpoint';

import { jsonObject } from './lossless-json.ts';

// What a copy's checkpoint holds for one partition (ADR 0038): the source's
// state; whether it was committed inside a reload that has not completed, so
// the partition's rows since its RESET are in the hidden target, as Flink's
// TwoPhaseCommitSinkFunction keeps its pending transaction in the checkpoint
// (ADR 0007); and the declarations of the stream it loaded, which a claim
// compares with the stream's, as Flink's restore checks each state's
// serializer snapshot.
export type CopyPosition = {
  readonly state: Json;
  readonly reloading: boolean;
  readonly declarations: Json;
};

export const copyPosition: Format<CopyPosition> = {
  version: 1,
  encode: (position) => position,
  decode: (version, json) => {
    if (version !== 1)
      throw new TypeError(`A copy position of version ${version} is unknown`);
    if (!jsonObject(json)) throw new TypeError('A copy position is an object');
    const { state, reloading, declarations } = json;
    if (
      state === undefined ||
      typeof reloading !== 'boolean' ||
      !jsonObject(declarations)
    )
      throw new TypeError(
        'A copy position holds a state, whether it is reloading, and the declarations of its stream',
      );
    return { state, reloading, declarations };
  },
};
