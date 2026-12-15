import Foundation
import XCTest

@testable import Jazz

final class AsOfTests: XCTestCase {
    private struct Show: Row {
        static let table = "shows"
        let id: Jazz.ID
        let venue: String
    }

    private struct Fixture: Decodable {
        let app: String
        let appId: String
        let serverUrl: String
        let deviceKey: String
        let id: Jazz.ID
        let before: UInt64
    }

    func testReadsTheShowBeforeItsEdit() async throws {
        guard let raw = ProcessInfo.processInfo.environment["JAZZ_AS_OF_TEST_FIXTURE"] else {
            throw XCTSkip("run with the jazz-ffi historical read fixture")
        }
        let fixture = try JSONDecoder().decode(Fixture.self, from: Data(raw.utf8))
        let db = try await Client.open(
            app: fixture.app,
            config: .client(
                appId: fixture.appId, serverUrl: fixture.serverUrl, auth: .deviceKey(fixture.deviceKey),
                storage: .memory
            )
        )
        let query = Query<Show>()
        let show = Show(id: fixture.id, venue: "Main Hall")
        let all = try await db.allAsOf(query, at: fixture.before)
        XCTAssertEqual(all.rows, [show])
        XCTAssertEqual(all.asOf, fixture.before)
        let one = try await db.oneAsOf(query, at: fixture.before)
        XCTAssertEqual(one.row, show)
        XCTAssertEqual(one.asOf, fixture.before)
        try await db.close()
    }

    func testHistoricalReadNeedsTheServer() async throws {
        let db = try await Client.open(app: notesApp, config: .local())
        do {
            _ = try await db.allAsOf(Query<Note>(), at: 0)
            XCTFail("a local client cannot read the past")
        } catch JazzError.refused(let message, _) {
            XCTAssertTrue(message.contains("historical_read_requires_server"))
        }
        try await db.close()
    }
}
