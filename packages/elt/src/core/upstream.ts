// The app that writes a store. id is the platform's identifier of the app, a
// bundle identifier on macOS, and name is what a user calls it.
export type UpstreamWriter = { readonly id: string; readonly name: string };

// What a source knows of the writer of a stream's upstream.
export type Upstream =
  // Current at each read: the app that writes it runs, the system fills it, or
  // the source reads the service itself.
  | { readonly kind: 'live' }
  // Written or fetched only at times: current as of the last one.
  | { readonly kind: 'periodic'; readonly at: Date }
  // Only this app writes it, and the app does not run. at is when the app last
  // wrote any store of its own: it ran then, so its other stores were current
  // then too.
  | {
      readonly kind: 'stopped';
      readonly at: Date;
      readonly writer: UpstreamWriter;
    };
