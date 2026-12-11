import Foundation

/// How far a transfer of large values has got, coarsely.
public enum TransferState: String, Decodable, Hashable, Sendable {
    case staging, waiting, transferring, done, failed
}

/// How many of a large value's bytes have moved.
public struct TransferProgress: Decodable, Hashable, Sendable {
    public var totalBytes: UInt64
    public var doneBytes: UInt64
    public var state: TransferState
}

/// One commit's upload of large values.
public struct Transfer: Decodable, Hashable, Sendable {
    /// The commit's id, as `MutationError.transaction` names it.
    public var transaction: String
    public var totalBytes: UInt64
    public var doneBytes: UInt64
    public var state: TransferState

    public var progress: TransferProgress {
        TransferProgress(totalBytes: totalBytes, doneBytes: doneBytes, state: state)
    }
}

extension Client {
    /// Every upload of large values under way, and the few that finished
    /// last, oldest first.
    public func transfers() async throws -> [Transfer] {
        try await Self.typed {
            let json = try await self.controlled { handle in try handle.transfers() }
            return try Coding.decode([Transfer].self, json)
        }
    }

    /// The uploads whose progress changed, as they change: each change of
    /// state at once, progress within a state at most every 100 ms. It
    /// fails with `JazzError.closed` once the app closes.
    public var transferChanges: AsyncThrowingStream<[Transfer], any Error> {
        Self.watch { listener in try self.handle.watchTransfers(listener: listener) } decode: {
            try Coding.decode([Transfer].self, $0)
        }
    }

    /// How much of the large value in `column` of row `id` this app holds;
    /// nil for a value held inline.
    public func downloadProgress<R: Row>(_ type: R.Type, id: Jazz.ID, column: String) async throws
        -> TransferProgress?
    {
        try await Self.typed {
            let json = try await self.controlled { handle in
                try handle.downloadProgress(table: R.table, id: id, column: column)
            }
            return json == "null" ? nil : try Coding.decode(TransferProgress.self, json)
        }
    }
}

/// A finished streamed write (`Client.upload`): the row it wrote, and its
/// value's upload to the server, as TS's write handle.
public struct Write<Value: Sendable>: Sendable {
    /// The row as written.
    public let value: Value
    /// The write's id, as `Transfer` and `MutationError` name it; nil when
    /// it wrote nothing.
    public let transaction: String?
    let client: Client

    /// How far the upload has got; nil for a write without large values
    /// (a value held inline), or one finished long enough ago to be
    /// forgotten (the last 64 finished are kept).
    public func progress() async throws -> TransferProgress? {
        guard let transaction else { return nil }
        let client = self.client
        return try await Client.typed {
            let json = try await client.controlled { handle in
                try handle.transferProgress(transaction: transaction)
            }
            return json == "null" ? nil : try Coding.decode(TransferProgress.self, json)
        }
    }

    /// The upload's progress, the current one first, then each change,
    /// until it is done or failed. A write without large values yields
    /// nothing.
    public var progressChanges: AsyncThrowingStream<TransferProgress, any Error> {
        let (stream, continuation) = AsyncThrowingStream<TransferProgress, any Error>.makeStream()
        let changes = client.transferChanges
        let write = self
        let task = Task {
            do {
                guard let current = try await write.progress() else {
                    continuation.finish()
                    return
                }
                continuation.yield(current)
                if current.state == .done || current.state == .failed {
                    continuation.finish()
                    return
                }
                for try await transfers in changes {
                    for transfer in transfers where transfer.transaction == write.transaction {
                        continuation.yield(transfer.progress)
                        if transfer.state == .done || transfer.state == .failed {
                            continuation.finish()
                            return
                        }
                    }
                }
                continuation.finish()
            } catch {
                continuation.finish(throwing: error)
            }
        }
        continuation.onTermination = { _ in task.cancel() }
        return stream
    }
}
