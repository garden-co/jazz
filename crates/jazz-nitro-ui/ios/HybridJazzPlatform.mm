#import <CommonCrypto/CommonDigest.h>
#import <Foundation/Foundation.h>
#import <Security/Security.h>

#include <JazzNitroUI/HybridJazzPlatform.hpp>

#include <stdexcept>

namespace margelo::nitro::jazz {

namespace {

// One Keychain service for Jazz's entries, so they never collide with the
// app's own items. Keys are already namespaced by jazz-tools.
NSString *const kKeychainService = @"dev.jazz.nitro-ui";

NSString *ToNSString(const std::string &value) {
  return [[NSString alloc] initWithBytes:value.data()
                                  length:value.size()
                                encoding:NSUTF8StringEncoding];
}

NSMutableDictionary *KeychainQuery(const std::string &key) {
  return [@{
    (__bridge id)kSecClass: (__bridge id)kSecClassGenericPassword,
    (__bridge id)kSecAttrService: kKeychainService,
    (__bridge id)kSecAttrAccount: ToNSString(key),
  } mutableCopy];
}

std::runtime_error KeychainError(const char *operation, OSStatus status) {
  return std::runtime_error(std::string("Jazz could not ") + operation +
                            " the Keychain (OSStatus " + std::to_string(status) + ")");
}

}  // namespace

std::string HybridJazzPlatform::getStorageRoot() {
  // Under Application Support: not user-visible, and iOS backup policy stays
  // platform-owned. The same location React Native's relay uses.
  NSFileManager *manager = [NSFileManager defaultManager];
  NSURL *support = [manager URLsForDirectory:NSApplicationSupportDirectory
                                   inDomains:NSUserDomainMask].firstObject;
  NSURL *root = [support URLByAppendingPathComponent:@"JazzRelay" isDirectory:YES];
  NSError *error = nil;
  if (![manager createDirectoryAtURL:root
         withIntermediateDirectories:YES
                          attributes:nil
                               error:&error]) {
    return {};
  }
  return std::string([[[root URLByResolvingSymlinksInPath] path] UTF8String]);
}

std::optional<std::string> HybridJazzPlatform::secureGet(const std::string &key) {
  NSMutableDictionary *query = KeychainQuery(key);
  query[(__bridge id)kSecReturnData] = @YES;
  query[(__bridge id)kSecMatchLimit] = (__bridge id)kSecMatchLimitOne;
  CFTypeRef result = NULL;
  OSStatus status = SecItemCopyMatching((__bridge CFDictionaryRef)query, &result);
  if (status == errSecItemNotFound) return std::nullopt;
  if (status != errSecSuccess) throw KeychainError("read", status);
  NSData *data = (__bridge_transfer NSData *)result;
  return std::string(static_cast<const char *>(data.bytes), data.length);
}

void HybridJazzPlatform::secureSet(const std::string &key, const std::string &value) {
  NSData *data = [NSData dataWithBytes:value.data() length:value.size()];
  NSMutableDictionary *query = KeychainQuery(key);
  // Readable after the first unlock, so background sync can open the account,
  // and restored with encrypted device backups.
  NSDictionary *attributes = @{
    (__bridge id)kSecValueData: data,
    (__bridge id)kSecAttrAccessible: (__bridge id)kSecAttrAccessibleAfterFirstUnlock,
  };
  OSStatus status =
      SecItemUpdate((__bridge CFDictionaryRef)query, (__bridge CFDictionaryRef)attributes);
  if (status == errSecItemNotFound) {
    [query addEntriesFromDictionary:attributes];
    status = SecItemAdd((__bridge CFDictionaryRef)query, NULL);
  }
  if (status != errSecSuccess) throw KeychainError("write", status);
}

std::string HybridJazzPlatform::sha256Hex(const std::string &value) {
  unsigned char digest[CC_SHA256_DIGEST_LENGTH];
  CC_SHA256(value.data(), static_cast<CC_LONG>(value.size()), digest);
  static const char *hex = "0123456789abcdef";
  std::string out;
  out.reserve(CC_SHA256_DIGEST_LENGTH * 2);
  for (unsigned char byte : digest) {
    out.push_back(hex[byte >> 4]);
    out.push_back(hex[byte & 0x0f]);
  }
  return out;
}

}  // namespace margelo::nitro::jazz
