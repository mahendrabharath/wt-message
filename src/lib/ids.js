import { types } from 'cassandra-driver';

/**
 * Time-ordered message id (TimeUUID). Replaces the Mongo per-chat $inc sequence:
 * Cassandra has no atomic auto-increment, so we use a time-ordered id as both the
 * message identity AND the ordering/clustering key. Newer messages sort after older.
 * Reliability is preserved — reconnect resync = "give me messages with id > lastSeenId".
 */
export const newMessageId = () => types.TimeUuid.now();

/** Parse a client-supplied id string back into a TimeUuid for range queries. */
export const parseMessageId = (s) => {
  if (!s) return null;
  try { return types.TimeUuid.fromString(String(s)); } catch { return null; }
};

export const newUuid = () => types.Uuid.random();
export const parseUuid = (s) => {
  try { return types.Uuid.fromString(String(s)); } catch { return null; }
};
