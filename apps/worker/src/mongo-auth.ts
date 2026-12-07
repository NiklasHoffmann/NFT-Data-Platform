import type { Db } from "mongodb";

/**
 * Reports which MongoDB user the worker is connected as, so a deploy that still runs on `root`
 * shows up in the startup log instead of going unnoticed.
 *
 * The app only reads and writes documents in its own database, so `readWrite` on that database is
 * all it needs. Validators, index retention (`npm run db:init`) and restores need more and run
 * separately with an admin user.
 */

/** Roles that reach beyond reading and writing documents in one database. */
const privilegedRoles = new Set([
  "root",
  "__system",
  "dbOwner",
  "dbAdmin",
  "userAdmin",
  "clusterAdmin",
  "clusterManager",
  "hostManager",
  "restore",
  "backup",
  "readWriteAnyDatabase",
  "dbAdminAnyDatabase",
  "userAdminAnyDatabase"
]);

export type MongoAuthSummary = {
  authenticated: boolean;
  users: string[];
  roles: string[];
  privilegedRoles: string[];
};

type ConnectionStatus = {
  authInfo?: {
    authenticatedUsers?: Array<{ user: string; db: string }>;
    authenticatedUserRoles?: Array<{ role: string; db: string }>;
  };
};

export function summarizeMongoAuth(status: ConnectionStatus): MongoAuthSummary {
  const users = (status.authInfo?.authenticatedUsers ?? []).map(({ user, db }) => `${user}@${db}`);
  const roleEntries = status.authInfo?.authenticatedUserRoles ?? [];

  return {
    authenticated: users.length > 0,
    users,
    roles: roleEntries.map(({ role, db }) => `${role}@${db}`),
    privilegedRoles: roleEntries
      .filter(({ role }) => privilegedRoles.has(role))
      .map(({ role, db }) => `${role}@${db}`)
  };
}

export async function describeMongoAuth(database: Db): Promise<MongoAuthSummary> {
  const status = (await database.command({ connectionStatus: 1 })) as ConnectionStatus;
  return summarizeMongoAuth(status);
}

/**
 * Logs the connected user once at startup. A privileged user is a warning, not an error: the app
 * works either way, it just has more access than it needs.
 */
export async function logMongoAuth(database: Db, nodeEnv: string): Promise<void> {
  try {
    const summary = await describeMongoAuth(database);

    if (summary.privilegedRoles.length > 0 && nodeEnv === "production") {
      console.warn("[worker] MongoDB user has more rights than the app needs; use a readWrite-only app user", {
        users: summary.users,
        privilegedRoles: summary.privilegedRoles
      });
      return;
    }

    console.log("[worker] MongoDB user", { users: summary.users, roles: summary.roles });
  } catch (error) {
    console.warn("[worker] could not read MongoDB connection status", {
      error: error instanceof Error ? error.message : String(error)
    });
  }
}
