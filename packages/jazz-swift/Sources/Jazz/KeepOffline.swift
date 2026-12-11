import Foundation
import JazzFFI

/// Names what `Client.keepOffline` keeps. Stable across launches.
public struct KeepID: Hashable, Sendable, Decodable {
    public let rawValue: Int64

    public init(rawValue: Int64) { self.rawValue = rawValue }

    public init(from decoder: any Decoder) throws {
        rawValue = try decoder.singleValueContainer().decode(Int64.self)
    }
}

/// One keep, as `Client.keptOffline()` lists it.
public struct Kept: Hashable, Sendable, Decodable {
    public let id: KeepID
    public let table: String
    public let columns: [String]
}

extension Client {
    /// Keeps the large `columns` (bytes or long strings) of every row `query`
    /// matches on this device: their whole values download now, and so do
    /// those of rows that join the query later and of new versions, while
    /// the app is online. The keep is saved, so it outlives a relaunch;
    /// keeping the same query and columns again returns the same id. To keep
    /// one row, query it by id.
    ///
    /// ```swift
    /// let kept = try await client.keepOffline(Query<File>().where(Files.folder.eq(folder)), columns: ["content"])
    /// let progress = try await client.keptProgress(kept) // doneBytes of totalBytes
    /// try await client.releaseOffline(kept)
    /// ```
    public func keepOffline<R>(_ query: Query<R>, columns: [String]) async throws -> KeepID {
        try await Self.typed {
            let json = try query.json(userInfo)
            let kept = try await self.controlled { handle in
                try handle.keepOffline(queryJson: json, columns: columns)
            }
            struct Answer: Decodable { let id: KeepID }
            return try Coding.decode(Answer.self, kept).id
        }
    }

    /// Stops keeping `id`. What was downloaded stays until its row changes.
    public func releaseOffline(_ id: KeepID) async throws {
        try await Self.typed {
            try await self.controlled { handle in try handle.releaseOffline(id: id.rawValue) }
        }
    }

    /// How much of what `id` keeps is on this device, summed over the rows
    /// of its query; `nil` when `id` is not kept.
    public func keptProgress(_ id: KeepID) async throws -> TransferProgress? {
        try await Self.typed {
            let json = try await self.controlled { handle in try handle.keptProgress(id: id.rawValue) }
            return try Coding.decode(TransferProgress?.self, json)
        }
    }

    /// What this device keeps offline.
    public func keptOffline() async throws -> [Kept] {
        try await Self.typed {
            let json = try await self.controlled { handle in try handle.keptOffline() }
            return try Coding.decode([Kept].self, json)
        }
    }
}
