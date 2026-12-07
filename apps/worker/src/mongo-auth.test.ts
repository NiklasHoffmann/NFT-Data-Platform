import { describe, expect, it } from "vitest";
import { summarizeMongoAuth } from "./mongo-auth";

describe("summarizeMongoAuth", () => {
  it("flags root as privileged", () => {
    const summary = summarizeMongoAuth({
      authInfo: {
        authenticatedUsers: [{ user: "root", db: "admin" }],
        authenticatedUserRoles: [{ role: "root", db: "admin" }]
      }
    });

    expect(summary).toEqual({
      authenticated: true,
      users: ["root@admin"],
      roles: ["root@admin"],
      privilegedRoles: ["root@admin"]
    });
  });

  it("accepts a readWrite-only app user", () => {
    const summary = summarizeMongoAuth({
      authInfo: {
        authenticatedUsers: [{ user: "nft_app", db: "admin" }],
        authenticatedUserRoles: [{ role: "readWrite", db: "nft_data_platform" }]
      }
    });

    expect(summary.privilegedRoles).toEqual([]);
    expect(summary.roles).toEqual(["readWrite@nft_data_platform"]);
  });

  it("flags dbAdmin and dbOwner next to readWrite", () => {
    const summary = summarizeMongoAuth({
      authInfo: {
        authenticatedUsers: [{ user: "nft_app", db: "admin" }],
        authenticatedUserRoles: [
          { role: "readWrite", db: "nft_data_platform" },
          { role: "dbAdmin", db: "nft_data_platform" },
          { role: "dbOwner", db: "other" }
        ]
      }
    });

    expect(summary.privilegedRoles).toEqual(["dbAdmin@nft_data_platform", "dbOwner@other"]);
  });

  it("reports an unauthenticated connection", () => {
    expect(summarizeMongoAuth({ authInfo: { authenticatedUsers: [], authenticatedUserRoles: [] } })).toEqual({
      authenticated: false,
      users: [],
      roles: [],
      privilegedRoles: []
    });
  });
});
