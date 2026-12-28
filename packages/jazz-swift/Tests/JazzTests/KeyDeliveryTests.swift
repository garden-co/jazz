import Foundation
import XCTest

@testable import Jazz

final class KeyDeliveryTests: XCTestCase {
    func testDeliveryNamesEachFailedSpaceAndItsReason() throws {
        let result = try Coding.decode(
            KeyDeliveryResult.self,
            #"{"delivered":2,"failed":1,"failures":[{"space":{"scopeId":"s","id":"p"},"reason":"database: refused"}]}"#
        )
        XCTAssertEqual(result.delivered, 2)
        XCTAssertEqual(result.failed, 1)
        XCTAssertEqual(
            result.failures,
            [DeliveryFailure(space: DeliverySpace(scopeId: "s", id: "p"), reason: "database: refused")]
        )
    }

    func testDeliveryWithoutFailuresDecodesAnEmptyList() throws {
        let result = try Coding.decode(KeyDeliveryResult.self, #"{"delivered":5,"failed":0}"#)
        XCTAssertEqual(result.delivered, 5)
        XCTAssertEqual(result.failures, [])
    }

    func testWaitingWritesDecodeTheRuntimesNames() throws {
        let writes = try Coding.decode(
            [WaitingWrite].self,
            #"[{"id":"7-n","rows":[{"table":"notes","id":"a"}],"waitsFor":{"type":"space-key","space":{"scopeId":"s","id":"p","table":"projects"}}},{"id":"8-n","rows":[{"table":"notes","id":"a"}],"waitsFor":{"type":"earlier-write"}}]"#
        )
        XCTAssertEqual(writes.map(\.id), ["7-n", "8-n"])
        XCTAssertEqual(writes[0].rows, [WaitingRow(table: "notes", id: "a")])
        XCTAssertEqual(writes[0].waitsFor.type, "space-key")
        XCTAssertEqual(writes[0].waitsFor.space, DeliverySpace(scopeId: "s", id: "p"))
        XCTAssertEqual(writes[1].waitsFor.type, "earlier-write")
        XCTAssertNil(writes[1].waitsFor.space)
    }

    func testMergeResolutionMetricsDecodeTheRuntimesNames() throws {
        let metrics = try Coding.decode(
            MergeResolutionMetrics.self,
            #"{"unresolved":2,"oldestUnresolvedMs":1500,"inFlight":1,"resolvedByWriter":3,"resolvedByWrite":4,"resolvedByFallback":5,"adopted":6,"retried":7,"refused":8}"#
        )
        XCTAssertEqual(metrics.unresolved, 2)
        XCTAssertEqual(metrics.oldestUnresolvedMs, 1500)
        XCTAssertEqual(metrics.inFlight, 1)
        XCTAssertEqual(metrics.resolvedByWriter, 3)
        XCTAssertEqual(metrics.resolvedByWrite, 4)
        XCTAssertEqual(metrics.resolvedByFallback, 5)
        XCTAssertEqual(metrics.adopted, 6)
        XCTAssertEqual(metrics.retried, 7)
        XCTAssertEqual(metrics.refused, 8)
        let none = try Coding.decode(
            MergeResolutionMetrics.self,
            #"{"unresolved":0,"oldestUnresolvedMs":null,"inFlight":0,"resolvedByWriter":0,"resolvedByWrite":0,"resolvedByFallback":0,"adopted":0,"retried":0,"refused":0}"#
        )
        XCTAssertNil(none.oldestUnresolvedMs)
    }
}
