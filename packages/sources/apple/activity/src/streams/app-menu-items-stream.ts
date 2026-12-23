import type { RecordDraft } from '@eltjs/elt';
import { AppMenuItem, type AppMenuItemEvent } from '@eltjs/sdk-apple-biome';

import { activityFields } from '../activity-values.ts';
import {
  BiomeActivityStream,
  type BiomeAddress,
  biomeAddress,
} from '../biome-activity-stream.ts';

const properties = {
  ...biomeAddress,
  bundleId: {
    ...activityFields.nullableText,
    description:
      'Bundle identifier of the app whose menu was used; NULL for a program that has none, such as one started from a bare executable.',
  },
} as const;

export class AppMenuItemsStream extends BiomeActivityStream<
  typeof properties,
  AppMenuItemEvent
> {
  readonly name = 'appMenuItems';
  readonly biome = new AppMenuItem();
  readonly browsing = false;
  readonly jsonSchema = {
    type: 'object',
    description:
      "One source record per use of an app's menu bar on this Mac (Biome App.MenuItem). The item's title is in payload.",
    properties,
    required: Object.keys(properties),
  } as const;

  protected record(
    event: AppMenuItemEvent,
    address: BiomeAddress,
  ): RecordDraft<typeof properties> {
    return {
      ...address,
      bundleId: event.bundleId ?? null,
    };
  }
}
