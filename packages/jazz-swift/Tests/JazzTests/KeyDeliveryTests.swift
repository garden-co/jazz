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
}
