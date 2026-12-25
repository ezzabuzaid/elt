import type { DatasetFeature } from '@eltjs/sdk-hugging-face-dataset';

// What a feature says of the values of its column that their type does not, in
// sentences for whoever reads the rows. undefined when it says no more.
export function featureComment(feature: DatasetFeature): string | undefined {
  return sentences(feature).join(' ') || undefined;
}

// A sentence for each ClassLabel, Image and Audio in the feature. `part` is where
// in a value of the column the feature is, and undefined for the value itself.
function sentences(feature: DatasetFeature, part?: string): string[] {
  const of = part === undefined ? '' : ` of ${part}`;
  const subject = part === undefined ? 'It' : capitalized(part);
  switch (feature.kind) {
    case 'image':
      return [`${subject} is a picture.`];
    case 'audio':
      return [
        feature.samplingRate === undefined
          ? `${subject} is a sound.`
          : `${subject} is a sound, which the library datasets reads at ${feature.samplingRate} Hz.`,
      ];
    case 'class-label': {
      const names = feature.names
        .map((name, value) => `${value} is ${name}`)
        .join(', ');
      return [part === undefined ? `${names}.` : `In ${part}, ${names}.`];
    }
    case 'list':
      return sentences(feature.item, `each item${of}`);
    case 'struct':
      return Array.from(feature.fields).flatMap(([name, field]) =>
        sentences(field, `the field ${JSON.stringify(name)}${of}`),
      );
    case 'other':
      return [];
  }
}

function capitalized(part: string): string {
  return `${part.charAt(0).toUpperCase()}${part.slice(1)}`;
}
