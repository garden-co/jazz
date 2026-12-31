import Foundation
import JazzFFI

// End-to-end encryption for an app that declares it. A device keeps its keys
// in a private store the app supplies (`EncryptionConfig.store`): Jazz ships
// none. The Keychain is the natural place for the secret that protects it.

/// One document of a private store, with its revision.
public struct StoredDocument: Sendable {
    public var bytes: Data
    public var revision: UInt64
    public init(bytes: Data, revision: UInt64) {
        self.bytes = bytes
        self.revision = revision
    }
}

/// A private-store revision or incarnation mismatch.
public enum PrivateStoreError: Error, Sendable {
    /// The document's revision is not the one expected.
    case conflict
    /// The scope is not of the incarnation given: it was deleted since.
    case wiped
}

/// Where a device keeps its encryption keys. It is called off the main
/// thread, one request at a time, so answer quickly. Keep the documents in
/// files you protect with a key the Keychain holds (`protect`, `unprotect`).
public protocol PrivateStore: Sendable {
    /// The incarnation of `scope`, creating the scope with a new random,
    /// non-zero incarnation if there is none.
    func openScope(_ scope: String) throws -> UInt64
    /// The document, or `nil` if there is none.
    func load(scope: String, doc: String) throws -> StoredDocument?
    /// Reads all documents and their revisions in one snapshot. Throws
    /// `PrivateStoreError.wiped` if the scope is absent or its incarnation changed.
    func loadAll(scope: String, incarnation: UInt64) throws -> [String: StoredDocument]
    /// Replaces the document if the scope is still of `incarnation` and the
    /// document's revision is still `expected` (`nil`: it must not exist),
    /// atomically, and returns the new revision. Otherwise throws
    /// `PrivateStoreError.wiped` or `.conflict` and writes nothing.
    func save(scope: String, incarnation: UInt64, doc: String, bytes: Data, expected: UInt64?) throws -> UInt64
    /// The names of the scope's documents.
    func list(scope: String) throws -> [String]
    /// Removes the scope and every document in it: its incarnation first,
    /// then its documents.
    func delete(scope: String) throws
    /// Protects a secret at rest (encrypts it with a key the platform keeps);
    /// `unprotect` recovers it.
    func protect(_ secret: Data) throws -> Data
    func unprotect(_ blob: Data) throws -> Data
}

/// What an app that declares end-to-end encryption opens with.
public struct EncryptionConfig: Sendable {
    /// This device's private store.
    public var store: any PrivateStore
    /// The deployment's environment: the same for every client of it.
    public var environment: String
    /// Add the signed-in creator to each new space.
    public var addCreatorAsMember: Bool

    public init(store: any PrivateStore, environment: String = "dev", addCreatorAsMember: Bool = true) {
        self.store = store
        self.environment = environment
        self.addCreatorAsMember = addCreatorAsMember
    }
}

/// Adapts the app's store to UniFFI. Hosts wipe secrets they own after use;
/// lowering and lifting a callback can make temporary UniFFI copies.
final class StoreBridge: JazzFFI.PrivateStore, @unchecked Sendable {
    let store: any PrivateStore
    init(_ store: any PrivateStore) { self.store = store }

    func openScope(scope: String) throws -> UInt64 { try call { try store.openScope(scope) } }

    func load(scope: String, doc: String) throws -> JazzFFI.StoredDocument? {
        try call {
            try store.load(scope: scope, doc: doc).map {
                JazzFFI.StoredDocument(bytes: $0.bytes, revision: $0.revision)
            }
        }
    }

    func loadAll(scope: String, incarnation: UInt64) throws -> [JazzFFI.ScopeDocument] {
        try call {
            try store.loadAll(scope: scope, incarnation: incarnation).map { doc, stored in
                JazzFFI.ScopeDocument(doc: doc, bytes: stored.bytes, revision: stored.revision)
            }
        }
    }

    func save(scope: String, incarnation: UInt64, doc: String, bytes: Data, expected: UInt64?) throws -> UInt64 {
        try call { try store.save(scope: scope, incarnation: incarnation, doc: doc, bytes: bytes, expected: expected) }
    }

    func list(scope: String) throws -> [String] { try call { try store.list(scope: scope) } }
    func delete(scope: String) throws { try call { try store.delete(scope: scope) } }

    func protect(secret: Data) throws -> Data {
        var input = secret.withUnsafeBytes { Data($0) }
        defer { wipe(&input) }
        return try call { try store.protect(input) }
    }

    func unprotect(blob: Data) throws -> Data {
        var secret = try call { try store.unprotect(blob) }
        defer { wipe(&secret) }
        return secret.withUnsafeBytes { Data($0) }
    }

    private func call<T>(_ block: () throws -> T) throws -> T {
        do { return try block() }
        catch PrivateStoreError.conflict { throw JazzFFI.PrivateStoreError.Conflict }
        catch PrivateStoreError.wiped { throw JazzFFI.PrivateStoreError.Wiped }
        catch { throw JazzFFI.PrivateStoreError.Failed(reason: "\(error)") }
    }
}

/// Zeroes `data`'s bytes in place (a copy shared with someone else is copied
/// first and left as it was).
func wipe(_ data: inout Data) {
    data.resetBytes(in: data.startIndex..<data.endIndex)
}

/// What the runtime's loop is doing.
public struct EncryptionState: Decodable, Sendable {
    /// `active`, `awaiting-approval` or `reenrolled`; `nil` before the first
    /// verification.
    public var status: String?
    public var error: String?
    public var stage: String?
}

/// A device of the account: active, or waiting for approval.
public struct Device: Decodable, Hashable, Sendable {
    public var id: String
    public var status: String
    /// Whether this device has published a request to be removed.
    public var removalRequested: Bool
}

/// A row granting an account membership in a space.
public struct SpaceMember: Decodable, Sendable {
    public let id: ID
    public let scopeId: ID
    public let identifier: ID
    public let accountId: ID
}

/// A space a delivery pass failed over: its scope (table identity) and row.
public struct DeliverySpace: Decodable, Sendable, Equatable {
    public let scopeId: String
    public let id: String
}

/// A space whose delivery pass failed, and why: `"<code>: <message>"`.
public struct DeliveryFailure: Decodable, Sendable, Equatable {
    public let space: DeliverySpace
    public let reason: String
}

/// The deliveries written and the spaces whose delivery failed in one pass,
/// each failed space in `failures` with its reason.
public struct KeyDeliveryResult: Decodable, Sendable {
    public let delivered: UInt64
    public let failed: UInt64
    public let failures: [DeliveryFailure]

    private enum CodingKeys: String, CodingKey {
        case delivered, failed, failures
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        delivered = try container.decode(UInt64.self, forKey: .delivered)
        failed = try container.decode(UInt64.self, forKey: .failed)
        failures = try container.decodeIfPresent([DeliveryFailure].self, forKey: .failures) ?? []
    }
}

/// A row a waiting write writes.
public struct WaitingRow: Decodable, Sendable, Equatable {
    public let table: String
    public let id: String
}

/// A write to encrypted columns that Jazz keeps on this device until the
/// space's key is settled, or a write that builds on one. The app shows it
/// like any other local write; no one else has it yet.
public struct WaitingWrite: Decodable, Sendable, Equatable {
    /// What it waits for: `space-key` with the space, `earlier-write` (a
    /// waiting write it builds on), or `unknown-key` (a key this device no
    /// longer holds).
    public struct Reason: Decodable, Sendable, Equatable {
        public let type: String
        public let space: DeliverySpace?
    }

    /// Names it for `Encryption.discardWaitingWrite(id:)`.
    public let id: String
    public let rows: [WaitingRow]
    public let waitsFor: Reason
}

/// How saving merged values of encrypted text columns is going on a device
/// (`Encryption.mergeResolutionMetrics()`). Every device that reads an
/// encrypted text cell edited on two devices at once computes the merge; one
/// device that may update the row saves it.
public struct MergeResolutionMetrics: Decodable, Sendable, Equatable {
    /// Merges this device computed that no device has saved yet, as far as it knows.
    public let unresolved: UInt64
    /// How long ago this device first saw the oldest of them, in
    /// milliseconds; `nil` when there is none.
    public let oldestUnresolvedMs: UInt64?
    /// Merged values this device sent whose outcome it doesn't know yet.
    public let inFlight: UInt64
    /// Merges of this device's own edits that it saved right after writing.
    public let resolvedByWriter: UInt64
    /// Merges this device saved because it wrote the row again.
    public let resolvedByWrite: UInt64
    /// Merges this device saved for another device, after a live query had
    /// them unsaved for a while.
    public let resolvedByFallback: UInt64
    /// Merges another device saved first, which this device took instead.
    public let adopted: UInt64
    /// Merges retried after the server found their inputs stale.
    public let retried: UInt64
    /// Merges the server refused for another reason; not tried again.
    public let refused: UInt64
}

/// The app's end-to-end encryption: this device's account, its other devices,
/// its recovery and its keys. Every call refuses for an app that declares
/// none (`JazzError.refused`, code `not-declared`).
public struct Encryption: Sendable {
    let client: Client

    /// The code of an encryption failure (`approval-code-mismatch`,
    /// `no-challenge`, `invalid-checksum`, ...), or `nil` for any other error.
    public static func code(of error: any Error) -> String? {
        switch error as? JazzError {
        case .refused(_, let code), .io(_, let code): return code
        default: return nil
        }
    }

    /// One of the runtime's operations by name (see the README), with its
    /// result as JSON.
    public func call(_ op: String, _ args: [String: JSONValue] = [:]) async throws -> JSONValue {
        try await call(op, args, as: JSONValue.self)
    }

    private func call<Result: Decodable>(
        _ op: String, _ args: [String: JSONValue] = [:], as type: Result.Type
    ) async throws -> Result {
        try await call(op, arguments: JSONValue.object(args), as: type)
    }

    private func call<Result: Decodable, Arguments: Encodable>(
        _ op: String, arguments: Arguments, as type: Result.Type
    ) async throws -> Result {
        try await Client.typed {
            let json = try Coding.json(arguments)
            let text = try await Client.run { try self.client.handle.encryptionCall(op: op, argsJson: json) }
            return try Coding.decode(type, text, self.client.userInfo)
        }
    }

    /// Verifies the account and enrols or recovers this device, waiting up to
    /// `timeout` seconds: `active`, `awaiting-approval` or `reenrolled`.
    public func ready(timeout: TimeInterval = 30) async throws -> String {
        // A negative, NaN or too large timeout would trap in the conversion.
        guard timeout >= 0, timeout * 1000 < Double(UInt64.max) else {
            throw JazzError.refused("the readiness timeout must be a non-negative number of seconds")
        }
        return try await call("waitUntilReady", arguments: ["timeoutMs": UInt64(timeout * 1000)], as: String.self)
    }

    /// What the runtime's loop is doing now.
    public func state() async throws -> EncryptionState {
        try await call("state", as: EncryptionState.self)
    }

    /// The reports waiting (`type`: `unreadable`, `missing-key`, `challenged`,
    /// `ready-failed`, `merge-fallback`, `merge-mismatch`,
    /// `merge-resolution-refused`, ...).
    public func reports() async throws -> [JSONValue] {
        try await call("reports", as: [JSONValue].self)
    }

    /// How saving merged values of encrypted text columns is going on this
    /// device since it opened. Memory only: it never waits for the runtime.
    public func mergeResolutionMetrics() async throws -> MergeResolutionMetrics {
        try await call("mergeResolutionMetrics", as: MergeResolutionMetrics.self)
    }

    /// This installation's device ID.
    public func deviceId() async throws -> String {
        try await call("deviceId", as: String.self)
    }

    /// The account's devices.
    public func devices() async throws -> [Device] {
        try await call("devices", as: [Device].self)
    }

    /// Starts approving a waiting device (on an approved one); `approvalCode`
    /// then `approve` finish it once the user confirmed both devices show the
    /// same code (`answer` is the new device's).
    public func challenge(deviceId: String) async throws {
        _ = try await call("challenge", ["deviceId": .string(deviceId)])
    }

    /// On the new device, once challenged: the code to show.
    public func answer() async throws -> String {
        try await call("answer", as: String.self)
    }

    /// On the approving device: the code to compare, `nil` until the new
    /// device answered.
    public func approvalCode(deviceId: String) async throws -> String? {
        try await call("approvalCode", ["deviceId": .string(deviceId)], as: String?.self)
    }

    /// Approves the device if `code` is the one `approvalCode` gave.
    public func approve(deviceId: String, code: String) async throws {
        _ = try await call("approve", ["deviceId": .string(deviceId), "code": .string(code)])
    }

    /// Admits an account to a space and returns its membership row, as an insert would.
    /// If the account is already a member, returns that member's existing row and writes nothing.
    @discardableResult
    public func addMember(table: String, id: ID, accountId: ID, tier: WriteTier? = nil) async throws -> SpaceMember {
        try await Client.typed {
            let row = try await Client.run {
                try self.client.handle.memberAdd(table: table, id: id, accountId: accountId, tier: tier?.rawValue)
            }
            return try Coding.decode(SpaceMember.self, row, self.client.userInfo)
        }
    }

    /// Lists the space's membership rows visible to the caller.
    public func listMembers(table: String, id: ID) async throws -> [SpaceMember] {
        try await Client.typed {
            let rows = try await Client.run { try self.client.handle.memberList(table: table, id: id) }
            return try Coding.decode([SpaceMember].self, rows, self.client.userInfo)
        }
    }

    /// Removes the account's visible membership rows. Returns the number the authority accepted.
    @discardableResult
    public func removeMember(table: String, id: ID, accountId: ID) async throws -> UInt64 {
        try await Client.typed {
            try await Client.run { try self.client.handle.memberRemove(table: table, id: id, accountId: accountId) }
        }
    }

    /// Removes a device and rotates the account.
    public func removeDevice(_ deviceId: String) async throws {
        _ = try await call("remove", ["deviceId": .string(deviceId)])
    }

    /// Runs a delivery pass for new members, newly approved devices and
    /// rotated spaces. Check the result's `failed` count for failures within
    /// the pass, and `failures` for each failed space and its reason.
    @discardableResult
    public func keysDeliver() async throws -> KeyDeliveryResult {
        try await call("keysDeliver", as: KeyDeliveryResult.self)
    }

    /// Rotates the key of the space row `id` of `table`.
    public func keysRotate(table: String, id: String) async throws {
        _ = try await call("keysRotate", ["table": .string(table), "id": .string(id)])
    }

    /// The writes this device keeps until a space's key is settled, oldest
    /// first. After a restart, they are listed once the device is connected.
    public func waitingWrites() async throws -> [WaitingWrite] {
        try await call("waitingWrites", as: [WaitingWrite].self)
    }

    /// Takes back a waiting write and those that build on it: their rows go
    /// back to what they were, for good, and no one else ever sees them.
    /// `false` if it no longer waits or may already have been sent, and then
    /// nothing is taken back.
    @discardableResult
    public func discardWaitingWrite(id: String) async throws -> Bool {
        try await call("discardWaitingWrite", ["id": .string(id)], as: Bool.self)
    }

    /// A new recovery phrase (24 words) to keep. It registers nothing:
    /// `recoveryRegister` does. Only for an account the app signs in itself (a
    /// device account's recovery is its account key).
    public func recoveryCreate() async throws -> String {
        struct CreatedRecovery: Decodable { let phrase: String }
        return try await call("recoveryCreate", as: CreatedRecovery.self).phrase
    }

    /// Registers the recovery root `phrase` gives, from a device that is active.
    public func recoveryRegister(phrase: String) async throws {
        _ = try await call("recoveryRegister", ["phrase": .string(phrase)])
    }

    /// Approves this new device with `phrase`: its status.
    public func recoveryRestore(phrase: String) async throws -> String {
        try await call("recoveryRestore", ["phrase": .string(phrase)], as: String?.self) ?? ""
    }
}

extension Client {
    /// The app's end-to-end encryption.
    public var encryption: Encryption { Encryption(client: self) }
}
