import Foundation

/// Who wrote a row (TS's `RowAuthor`): their Jazz account and, for a
/// backend sign-in, the identity `authenticate` returned (`subject` is its
/// `userId`).
public struct RowAuthor: Decodable, Hashable, Sendable {
    public struct Identity: Decodable, Hashable, Sendable {
        public var issuer: String
        public var subject: String
    }

    /// The Jazz account.
    public var account: String
    public var identity: Identity?
}

/// Edit metadata of a row, from Jazz's magic columns (`$createdAt`,
/// `$createdBy`, `$updatedAt`, `$updatedBy`).
public struct RowMetadata: Decodable, Hashable, Sendable {
    /// When the row was first created.
    public var createdAt: Date
    /// Who created it.
    public var createdBy: RowAuthor
    /// When the row was last updated.
    public var updatedAt: Date
    /// Who last updated it.
    public var updatedBy: RowAuthor

    enum CodingKeys: String, CodingKey {
        case createdAt = "$createdAt"
        case createdBy = "$createdBy"
        case updatedAt = "$updatedAt"
        case updatedBy = "$updatedBy"
    }

    static let columns: [JSONValue] = ["$createdAt", "$createdBy", "$updatedAt", "$updatedBy"].map {
        .string($0)
    }
}

/// A row with its edit metadata (`query.withMetadata()`). Its columns read
/// through as on the row: `task.title`, `task.createdAt`.
@dynamicMemberLookup
public struct WithMetadata<R: Row>: Hashable, Sendable, Identifiable {
    public var row: R
    public var metadata: RowMetadata

    public var id: Jazz.ID { row.id }
    public var createdAt: Date { metadata.createdAt }
    public var createdBy: RowAuthor { metadata.createdBy }
    public var updatedAt: Date { metadata.updatedAt }
    public var updatedBy: RowAuthor { metadata.updatedBy }

    public subscript<T>(dynamicMember path: KeyPath<R, T>) -> T { row[keyPath: path] }
}

/// A query whose rows come with their edit metadata
/// (`Query.withMetadata()`): read it with `jazz.all` or `jazz.watch`.
public struct MetadataQuery<R: Row>: Sendable {
    let query: Query<R>

    func json(_ userInfo: [CodingUserInfoKey: any Sendable] = [:]) throws -> String {
        var object = try query.object(withTable: true, userInfo: userInfo)
        object["select"] = .array([.string("*")] + RowMetadata.columns)
        return try Coding.json(JSONValue.object(object))
    }

    static func decode(_ object: [String: JSONValue], _ userInfo: [CodingUserInfoKey: any Sendable]) throws
        -> WithMetadata<R>
    {
        let json = try Coding.json(JSONValue.object(object))
        return WithMetadata(
            row: try Coding.decode(R.self, json, userInfo),
            metadata: try Coding.decode(RowMetadata.self, json))
    }
}

extension Query {
    /// These rows with when and by whom each was created and last updated
    /// (TS's `select("*", "$createdAt", "$createdBy", …)`).
    public func withMetadata() -> MetadataQuery<R> { MetadataQuery(query: self) }
}

extension Row {
    /// When rows were created, for `where` and `orderBy`
    /// (`JazzApp.tasks.query().orderBy(JazzApp.Task.createdAt.desc)`).
    public static var createdAt: Column<Self, Date> { Column("$createdAt") }
    /// When rows were last updated, for `where` and `orderBy`.
    public static var updatedAt: Column<Self, Date> { Column("$updatedAt") }
}

extension Client {
    /// `query`'s rows, each with its edit metadata.
    public func all<R>(_ query: MetadataQuery<R>, tier: ReadTier? = nil) async throws -> [WithMetadata<R>] {
        try await Self.typed {
            let json = try query.json(userInfo)
            let rows = try await self.controlled { handle in
                if let tier { try handle.allAt(queryJson: json, tier: tier.rawValue) } else { try handle.all(queryJson: json) }
            }
            let userInfo = userInfo
            return try Coding.decode([[String: JSONValue]].self, rows).map {
                try MetadataQuery<R>.decode($0, userInfo)
            }
        }
    }

    /// `query`'s rows with their edit metadata each time they change, in its
    /// `orderBy` order. Stop iterating (or cancel the task) to unsubscribe.
    public func watch<R>(_ query: MetadataQuery<R>, tier: ReadTier? = nil)
        -> AsyncThrowingStream<[WithMetadata<R>], any Error>
    {
        let userInfo = userInfo
        return watchRows(raw(json: { try query.json(userInfo) }, tier: tier), key: "id") { rows in
            try query.query.sort(rows).map { try MetadataQuery<R>.decode($0, userInfo) }
        }
    }

    /// The versions `history` reads each time one is accepted, oldest first.
    /// Stop iterating (or cancel the task) to unsubscribe.
    public func watch<R>(_ history: History<R>, tier: ReadTier? = nil)
        -> AsyncThrowingStream<[Version<R>], any Error>
    {
        let userInfo = userInfo
        return watchRows(raw(json: { try history.json() }, tier: tier), key: "$key") { rows in
            try rows.map { object -> (Version<R>, String) in
                let json = try Coding.json(JSONValue.object(object))
                let meta = try Coding.decode(HistoryMeta.self, json)
                let version = Version(
                    row: try Coding.decode(R.self, json, userInfo),
                    transactionId: meta.history.transactionId, acceptedAt: meta.history.acceptedAt)
                guard case .string(let key)? = object["$key"] else {
                    throw JazzError.decoding("a history result has no key")
                }
                return (version, key)
            }
            .sorted { a, b in
                a.0.acceptedAt != b.0.acceptedAt ? a.0.acceptedAt < b.0.acceptedAt : a.1 < b.1
            }
            .map(\.0)
        }
    }

    /// A subscription's whole result each time it changes: results kept by
    /// `key` (`id`, or `$key` where one row is several results).
    func watchRows<T: Sendable>(
        _ upstream: AsyncThrowingStream<RawDelta, any Error>, key: String,
        _ present: @escaping @Sendable ([[String: JSONValue]]) throws -> [T]
    ) -> AsyncThrowingStream<[T], any Error> {
        AsyncThrowingStream { continuation in
            let task = _Concurrency.Task {
                var rows: [String: [String: JSONValue]] = [:]
                do {
                    for try await delta in upstream {
                        if delta.reset { rows = [:] }
                        for row in delta.added + delta.updated {
                            if case .string(let id)? = row[key] { rows[id] = row }
                        }
                        for id in key == "id" ? delta.removed : (delta.removedKeys ?? []) { rows[id] = nil }
                        continuation.yield(try present(Array(rows.values)))
                    }
                    continuation.finish()
                } catch {
                    continuation.finish(throwing: JazzError.wrap(error))
                }
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }
}
