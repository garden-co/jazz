package com.margelo.nitro.jazz

import android.content.Context
import com.margelo.nitroui.runtime.NitroActivity
import com.margelo.nitroui.runtime.NitroActivityInitializer

/**
 * Keeps the application context for [HybridJazzPlatform]. NitroActivity calls
 * this before it starts JavaScript (`nitroUI.android.activityInitializer` in
 * package.json). Apps that host the runtime outside NitroActivity call
 * [initialize] themselves before evaluating JavaScript.
 */
object JazzNitroUIModule : NitroActivityInitializer {
  @Volatile private var applicationContext: Context? = null

  override fun onCreate(activity: NitroActivity) {
    initialize(activity)
  }

  @JvmStatic
  fun initialize(context: Context) {
    applicationContext = context.applicationContext
  }

  internal fun context(): Context =
    applicationContext
      ?: throw IllegalStateException(
        "Jazz is not initialized: call JazzNitroUIModule.initialize(context) before running JavaScript",
      )
}
