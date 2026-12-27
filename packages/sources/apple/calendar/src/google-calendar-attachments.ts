import { writeFile } from 'node:fs/promises';

import { untilAborted } from '@zukhruf/async';

import {
  GoogleGrantRevokedError,
  type GoogleRequester,
  download,
  messageOf,
  reasonsOf,
  statusOf,
} from '@eltjs/google-auth';

import type { CalendarAttachmentFetcher } from './apple-calendar-source.ts';

const DRIVE = 'https://www.googleapis.com/drive/v3/files';
const GMAIL = 'https://gmail.googleapis.com/gmail/v1/users/me';

// 403 reasons that mean this account may not have the file. Any other 403
// (rate limits, a disabled API, a scope missing from the grant) rejects, so a
// throttled run fails instead of loading null bytes.
const NO_ACCESS = new Set([
  'forbidden',
  'insufficientFilePermissions',
  'appNotAuthorizedToFile',
  'domainPolicy',
  'cannotDownloadAbusiveFile',
  // The owner shares the file with downloads off for its readers.
  'cannotDownloadFile',
  // Drive exports a Google Docs file only up to 10 MB, and exports no folder.
  'exportSizeLimitExceeded',
  'cannotExportFile',
]);

type DriveFile = { readonly fileId: string; readonly resourceKey?: string };

type GoogleAttachment =
  | ({ readonly kind: 'drive' } & DriveFile)
  | { readonly kind: 'gmail'; readonly id: string; readonly partId: string };

/**
 * Downloads Calendar ATTACH references that point into Google: Drive files
 * (native Docs, Sheets and Slides exported as PDF, shortcuts followed to their
 * target) and Gmail message attachments (Calendar stores them as
 * `?view=att&th=…&attid=0.N`). Resolves false for any other URL and for a file
 * this account cannot open; every other failure rejects. When the read's signal
 * aborts, the download rejects at once with its reason.
 *
 * `session` opens the Google session at the first attachment in Google, since
 * opening one can ask the user for consent. The open session serves every
 * attachment after it until Google refuses it. A session that is refused or
 * fails to open fails that download, and the next attachment in Google opens
 * another. A read that stops leaves a session that is still opening, which
 * then serves the next one: `session` gets no signal, because it is not the
 * session of one read.
 */
export function googleCalendarAttachments(
  session: () => Promise<GoogleRequester>,
): CalendarAttachmentFetcher {
  let open = openedOnce(session);
  return async ({ uri }, path, signal) => {
    const attachment = parseGoogleAttachment(uri);
    if (attachment === undefined) return false;
    signal?.throwIfAborted();
    const opened = open;
    // A session that another attachment opened since stays.
    const replace = () => {
      if (open === opened) open = openedOnce(session);
    };
    const opening = async () => {
      try {
        return await opened();
      } catch (error) {
        replace();
        throw error;
      }
    };
    const requester = await untilAborted(opening(), signal);
    try {
      if (attachment.kind === 'drive') {
        await driveFile(requester, attachment, path, signal);
        return true;
      }
      const bytes = await gmailAttachment(
        requester,
        attachment.id,
        attachment.partId,
        signal,
      );
      if (bytes === undefined) return false;
      await writeFile(path, bytes);
      return true;
    } catch (error) {
      // Google refuses the session itself in two answers, and only another one
      // can pass: a 401, from an API that no longer takes the access token or
      // from a refresh whose OAuth client is gone, and `invalid_grant`, a 400,
      // from a refresh of a revoked grant. Every other refusal is about the
      // request (a 404, a rate limit, a 403) and keeps the session.
      if (statusOf(error) === 401 || GoogleGrantRevokedError.matches(error))
        replace();
      // The error of a stopped read is the reason of the signal, whatever the
      // requester gave: Google can refuse just before the abort, and a write of
      // the file can fail after it.
      signal?.throwIfAborted();
      const status = statusOf(error);
      const reasons = reasonsOf(error);
      if (
        status === 404 ||
        (status === 403 && reasons.some((r) => NO_ACCESS.has(r)))
      )
        return false;
      if (status === undefined) throw error;
      throw new Error(
        `Google answered ${status}${reasons.length > 0 ? ` (${reasons.join(', ')})` : ''} for the attachment ${uri}: ${messageOf(error)}`,
        { cause: error },
      );
    }
  };
}

/**
 * Opens the session at the first call, and gives that one to each call after
 * it, also while it opens.
 */
function openedOnce(
  session: () => Promise<GoogleRequester>,
): () => Promise<GoogleRequester> {
  let opening: Promise<GoogleRequester> | undefined;
  return () => (opening ??= session());
}

function parseGoogleAttachment(uri: string): GoogleAttachment | undefined {
  if (uri.startsWith('?')) {
    const query = new URLSearchParams(uri.slice(1));
    const id = query.get('th');
    const attid = query.get('attid');
    if (
      query.get('view') !== 'att' ||
      id === null ||
      id === '' ||
      attid?.startsWith('0.') !== true
    )
      return undefined;
    // Gmail numbers attachments from the message root "0"; the API omits it.
    return { kind: 'gmail', id, partId: attid.slice(2) };
  }
  if (!URL.canParse(uri)) return undefined;
  const url = new URL(uri);
  if (url.hostname !== 'drive.google.com' && url.hostname !== 'docs.google.com')
    return undefined;
  const fileId =
    /\/d\/([\w-]+)/.exec(url.pathname)?.[1] ?? url.searchParams.get('id');
  if (fileId === null || fileId === '') return undefined;
  // A link-shared file's URL carries the key Drive needs to open it.
  const resourceKey = url.searchParams.get('resourcekey');
  return {
    kind: 'drive',
    fileId,
    ...(resourceKey === null || resourceKey === '' ? {} : { resourceKey }),
  };
}

async function driveFile(
  requester: GoogleRequester,
  { fileId, resourceKey }: DriveFile,
  path: string,
  signal: AbortSignal | undefined,
): Promise<void> {
  const file = `${DRIVE}/${encodeURIComponent(fileId)}`;
  const headers =
    resourceKey === undefined
      ? undefined
      : { 'X-Goog-Drive-Resource-Keys': `${fileId}/${resourceKey}` };
  const metadata = await requester.request({
    url: `${file}?fields=mimeType,shortcutDetails&supportsAllDrives=true`,
    signal,
    ...(headers ? { headers } : {}),
  });
  const mimeType = field(metadata.data, 'mimeType');
  if (mimeType === 'application/vnd.google-apps.shortcut') {
    const shortcut = field(metadata.data, 'shortcutDetails');
    const targetId = field(shortcut, 'targetId');
    const targetKey = field(shortcut, 'targetResourceKey');
    if (typeof targetId !== 'string')
      throw new TypeError(`Drive shortcut ${fileId} has no target`);
    return driveFile(
      requester,
      {
        fileId: targetId,
        ...(typeof targetKey === 'string' ? { resourceKey: targetKey } : {}),
      },
      path,
      signal,
    );
  }
  await download(
    requester,
    {
      url:
        typeof mimeType === 'string' &&
        mimeType.startsWith('application/vnd.google-apps.')
          ? `${file}/export?mimeType=application%2Fpdf`
          : `${file}?alt=media&supportsAllDrives=true`,
      signal,
      ...(headers ? { headers } : {}),
    },
    path,
  );
}

async function gmailAttachment(
  requester: GoogleRequester,
  id: string,
  partId: string,
  signal: AbortSignal | undefined,
): Promise<Uint8Array | undefined> {
  const messages = await gmailMessages(requester, id, signal);
  for (const message of messages) {
    const messageId = field(message, 'id');
    const part = findPart(field(message, 'payload'), partId);
    if (typeof messageId !== 'string' || part === undefined) continue;
    const body = field(part, 'body');
    const inline = field(body, 'data');
    if (typeof inline === 'string') return Buffer.from(inline, 'base64url');
    const attachmentId = field(body, 'attachmentId');
    if (typeof attachmentId !== 'string') continue;
    const attachment = await requester.request({
      url: `${GMAIL}/messages/${encodeURIComponent(messageId)}/attachments/${encodeURIComponent(attachmentId)}`,
      signal,
    });
    const data = field(attachment.data, 'data');
    if (typeof data !== 'string')
      throw new TypeError(`Gmail returned no attachment data for ${id}`);
    return Buffer.from(data, 'base64url');
  }
  // No message carries the part: the attachment is unreachable, like a 404.
  return undefined;
}

// Calendar's `th` is usually a message id; fall back to a thread with that id.
async function gmailMessages(
  requester: GoogleRequester,
  id: string,
  signal: AbortSignal | undefined,
): Promise<unknown[]> {
  try {
    const message = await requester.request({
      url: `${GMAIL}/messages/${encodeURIComponent(id)}?format=full`,
      signal,
    });
    return [message.data];
  } catch (error) {
    if (statusOf(error) !== 404) throw error;
    const thread = await requester.request({
      url: `${GMAIL}/threads/${encodeURIComponent(id)}?format=full`,
      signal,
    });
    const messages = field(thread.data, 'messages');
    if (!Array.isArray(messages)) return [];
    const list: unknown[] = messages;
    return list;
  }
}

function findPart(part: unknown, partId: string): unknown {
  if (field(part, 'partId') === partId) return part;
  const children = field(part, 'parts');
  if (!Array.isArray(children)) return undefined;
  for (const child of children) {
    const match = findPart(child, partId);
    if (match !== undefined) return match;
  }
  return undefined;
}

function field(value: unknown, key: string): unknown {
  return value !== null && typeof value === 'object'
    ? Reflect.get(value, key)
    : undefined;
}
