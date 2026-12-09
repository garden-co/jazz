package com.margelo.nitro.jazz

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import java.io.File
import java.security.KeyStore
import java.security.MessageDigest
import javax.crypto.AEADBadTagException
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

/**
 * Android implementation of `JazzPlatform`.
 *
 * Secure values are encrypted with an AES-GCM key that never leaves the
 * Android Keystore and kept in a private SharedPreferences file. Keystore keys
 * are not part of backups, so a value restored onto another device cannot be
 * decrypted: it reads as absent, like the relay store under noBackupFilesDir,
 * and the device starts with a fresh account selection.
 */
class HybridJazzPlatform : HybridJazzPlatformSpec() {
  override val storageRoot: String
    get() {
      // The same directory React Native's relay uses: app-private and never
      // backed up, so a restored device resyncs instead of reopening a copy.
      val root = File(JazzNitroUIModule.context().noBackupFilesDir, "jazz-relay")
      if (!root.isDirectory && !root.mkdirs()) return ""
      return root.canonicalPath
    }

  override fun secureGet(key: String): String? {
    val stored = preferences().getString(key, null) ?: return null
    val bytes = Base64.decode(stored, Base64.NO_WRAP)
    if (bytes.size <= IV_BYTES) return null
    val cipher = Cipher.getInstance(TRANSFORMATION)
    cipher.init(
      Cipher.DECRYPT_MODE,
      secretKey(),
      GCMParameterSpec(TAG_BITS, bytes, 0, IV_BYTES),
    )
    val plain =
      try {
        cipher.doFinal(bytes, IV_BYTES, bytes.size - IV_BYTES)
      } catch (_: AEADBadTagException) {
        // Sealed by a Keystore key this device doesn't hold (restored backup).
        return null
      }
    return String(plain, Charsets.UTF_8)
  }

  override fun secureSet(key: String, value: String) {
    val cipher = Cipher.getInstance(TRANSFORMATION)
    cipher.init(Cipher.ENCRYPT_MODE, secretKey())
    val iv = cipher.iv
    check(iv.size == IV_BYTES) { "Unexpected AES-GCM IV length ${iv.size}" }
    val sealed = cipher.doFinal(value.toByteArray(Charsets.UTF_8))
    val stored = Base64.encodeToString(iv + sealed, Base64.NO_WRAP)
    // commit, not apply: the account store's read/modify/write runs inside a
    // native file lock and must be durable before the lock is released.
    check(preferences().edit().putString(key, stored).commit()) {
      "Jazz could not write its secure account storage"
    }
  }

  override fun sha256Hex(value: String): String {
    val digest = MessageDigest.getInstance("SHA-256").digest(value.toByteArray(Charsets.UTF_8))
    return digest.joinToString("") { "%02x".format(it) }
  }

  private fun preferences() =
    JazzNitroUIModule.context().getSharedPreferences(PREFERENCES, Context.MODE_PRIVATE)

  private fun secretKey(): SecretKey {
    val keyStore = KeyStore.getInstance(ANDROID_KEYSTORE).apply { load(null) }
    (keyStore.getKey(KEY_ALIAS, null) as? SecretKey)?.let { return it }
    val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, ANDROID_KEYSTORE)
    generator.init(
      KeyGenParameterSpec.Builder(
        KEY_ALIAS,
        KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT,
      )
        .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
        .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
        .setKeySize(256)
        .build(),
    )
    return generator.generateKey()
  }

  companion object : HybridJazzPlatformSpec.Companion {
    override fun constructor() = HybridJazzPlatform()

    private const val ANDROID_KEYSTORE = "AndroidKeyStore"
    private const val KEY_ALIAS = "dev.jazz.nitro-ui.secure-store"
    private const val PREFERENCES = "dev.jazz.nitro-ui.secure-store"
    private const val TRANSFORMATION = "AES/GCM/NoPadding"
    private const val IV_BYTES = 12
    private const val TAG_BITS = 128
  }
}
