plugins {
    kotlin("jvm") version "2.2.21"
    kotlin("plugin.serialization") version "2.2.21"
    application
}

dependencies {
    implementation("tools.jazz:jazz-kotlin:__VERSION__")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.9.0")
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

kotlin {
    compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) }
}

// build/kotlin.mjs sets -Pasof=true when the installed jazz-kotlin has historical reads.
sourceSets.main { kotlin.srcDir(if (project.findProperty("asof") == "true") "src/asof/kotlin" else "src/noasof/kotlin") }
// And -Psession=true when it has JazzSession.
sourceSets.main { kotlin.srcDir(if (project.findProperty("session") == "true") "src/session/kotlin" else "src/nosession/kotlin") }

application { mainClass.set("lifecycle.DriverKt") }

// Resolves everything the build needs, so the build runs --offline and only the fetch retries.
tasks.register("fetchDependencies") {
    doLast {
        (buildscript.configurations + configurations).filter { it.isCanBeResolved }.forEach { it.resolve() }
    }
}
