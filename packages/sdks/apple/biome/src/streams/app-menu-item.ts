import type { ProtobufMessage } from '@eltjs/codec-protobuf';

import { BiomeStream } from '../biome-stream.ts';

export type AppMenuItemEvent = {
  readonly bundleId: string | undefined;
};

// A use of an app's menu bar. Field 1 is the app, absent for a program without
// a bundle identifier; field 3 is the item's title.
export class AppMenuItem extends BiomeStream<AppMenuItemEvent> {
  readonly name = 'App.MenuItem';
  readonly maximumAgeDays = 28;

  decode(message: ProtobufMessage): AppMenuItemEvent {
    return { bundleId: message.string(1) };
  }
}
