import Foundation
import Jazz
import StagePlan
import XCTest

/// Jazz's magic columns (`$createdAt`, `$createdBy`, `$updatedAt`,
/// `$updatedBy`) and live history, as TS reads them.
final class MetadataTests: XCTestCase {
    struct TimedOut: Error {}

    func testRowsComeWithWhenAndByWhomTheyWereWritten() async throws {
        let relay = try await TestRelay()
        let app = try await relay.user()
        let me = try await app.jazz.account()
        let before = Date().addingTimeInterval(-5)
        let show = try await app.show(named: "Metadata")
        let load = try await app.addTask("Load in", to: show)
        try await Task.sleep(nanoseconds: 20_000_000)
        let second = try await app.addTask("Sound check", to: show)
        try await app.jazz.update(load.id, JazzApp.TaskPatch(title: .set("Load in early")))
        let tasks = JazzApp.tasks.self

        let rows = try await app.jazz.all(
            tasks.query().where(tasks.showId.eq(show.id)).orderBy(JazzApp.Task.createdAt.asc).withMetadata())
        XCTAssertEqual(rows.map(\.id), [load.id, second.id])
        XCTAssertEqual(rows[0].title, "Load in early")
        XCTAssertEqual(rows[0].createdBy.account, me)
        XCTAssertEqual(rows[0].updatedBy.account, me)
        XCTAssertGreaterThan(rows[0].createdAt, before)
        XCTAssertGreaterThanOrEqual(rows[0].updatedAt, rows[0].createdAt)
        XCTAssertLessThanOrEqual(rows[0].createdAt, rows[1].createdAt)

        // Filtered and ordered by them, newest first.
        let newest = try await app.jazz.all(
            tasks.query().where(tasks.showId.eq(show.id), JazzApp.Task.createdAt.gte(rows[1].createdAt))
                .orderBy(JazzApp.Task.createdAt.desc))
        XCTAssertEqual(newest.first?.id, second.id)

        // Live, with their metadata.
        let watched = try await first(
            of: app.jazz.watch(tasks.query().where(tasks.showId.eq(show.id)).withMetadata()),
            where: { $0.count == 2 })
        XCTAssertEqual(Set(watched.map(\.createdBy.account)), [me])
        try await app.jazz.close()
    }

    func testHistoryIsWatchedVersionByVersion() async throws {
        let relay = try await TestRelay()
        let app = try await relay.user()
        let show = try await app.show(named: "Lyrics")
        let task = try await app.addTask("Verse 1", to: show)
        let tasks = JazzApp.tasks.self
        let history = tasks.query().where(tasks.id.eq(task.id)).history()
        try await app.jazz.waitForSync(.global)
        let versions = app.jazz.watch(history, tier: .remote)
        try await app.jazz.update(task.id, JazzApp.TaskPatch(title: .set("Verse 2")), tier: .global)
        try await app.jazz.update(task.id, JazzApp.TaskPatch(title: .set("Verse 3")), tier: .global)
        let all = try await first(of: versions, where: { $0.count >= 3 })
        XCTAssertEqual(all.map(\.row.title), ["Verse 1", "Verse 2", "Verse 3"])
        XCTAssertEqual(Set(all.map(\.transactionId)).count, all.count)
        try await app.jazz.close()
    }

    func first<T: Sendable>(
        of stream: AsyncThrowingStream<T, any Error>, where matches: @escaping @Sendable (T) -> Bool
    ) async throws -> T {
        try await withThrowingTaskGroup(of: T.self) { group in
            group.addTask {
                for try await value in stream where matches(value) { return value }
                throw TimedOut()
            }
            group.addTask {
                try await Task.sleep(nanoseconds: 10_000_000_000)
                throw TimedOut()
            }
            defer { group.cancelAll() }
            return try await group.next()!
        }
    }
}
