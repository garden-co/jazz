import assert from "node:assert/strict";
import fs from "node:fs";
import { execFileSync } from "node:child_process";
import os from "node:os";
import path from "node:path";
import test, { after } from "node:test";
import * as ts from "typescript/ast";
import { API } from "typescript/sync";
import { DEVICE_DIAGNOSTIC_CODES } from "../src/device-diagnostics.ts";

const api = new API();
after(() => api.close());

const root = path.resolve(import.meta.dirname, "..");
const read = (file) => fs.readFileSync(path.join(root, file), "utf8");

// Documentation is part of the native-package contract. Normalize prose
// formatting so legitimate wrapping/Markdown emphasis edits do not turn this
// into a brittle snapshot, while materially stronger or weaker claims fail.
const prose = (text) => text.replace(/[`*]/g, "").replace(/\s+/g, " ").trim();

function assertCurrentRnBoundary(packageReadme, installGuide, spec) {
  assert.match(
    packageReadme,
    /supported React Native client/,
    "the package must describe the supported client",
  );
  assert.match(
    packageReadme,
    /createJazzClient.*signs in a device account or your backend's user.*matching native development or release build/i,
    "persistent clients must keep the session's sign-in and the native-build requirements",
  );
  assert.match(
    packageReadme,
    /two physical JSI runtimes.*remains pending/i,
    "same-runtime alias coverage must not be advertised as a multi-runtime device proof",
  );
  assert.match(
    installGuide,
    /supported in the beta.*jazz-tools\/react-native.*jazz-rn.*matching development or release build.*Expo Go is unsupported/i,
    "the public install guide must retain the native-build boundary",
  );
  assert.match(
    spec,
    /physical JSI runtime.*pending/i,
    "the normative implementation sequence must retain the missing physical-runtime proof",
  );
  assert.doesNotMatch(
    packageReadme,
    /high-level jazz client.*under restoration|modules deliberately report that the Rust relay artifact is unavailable/i,
    "removed pre-foreground claims must not survive in the packaging README",
  );
}

function jobSection(workflow, job) {
  const escapedJob = job.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const section = new RegExp(
    `^  ${escapedJob}:\\n([\\s\\S]*?)(?=^  [A-Za-z0-9_-]+:|(?![\\s\\S]))`,
    "m",
  ).exec(workflow)?.[1];
  assert.ok(section, `workflow is missing ${job}`);
  return section;
}

function jobIfCondition(workflow, job) {
  const section = jobSection(workflow, job);
  const condition = /^    if: >-\n([\s\S]*?)(?=^    (?:name|runs-on):)/m.exec(section)?.[1];
  assert.ok(condition, `${job} must have a block scalar if condition before name/runs-on`);
  return condition.replace(/\s+/g, " ").trim();
}

function assertRnDeviceWorkflowContract(workflow) {
  const ios = jobIfCondition(workflow, "ios-simulator");
  const android = jobIfCondition(workflow, "android-device-acceptance");
  assert.equal(
    android,
    ios,
    "Android and iOS native device jobs must use one identical opt-in contract",
  );
  assert.match(
    android,
    /github\.event_name == 'workflow_dispatch' \|\| inputs\.artifacts_run_id != '' \|\| \( contains\(github\.event\.pull_request\.labels\.\*\.name, 'rn-preview-release'\) && github\.event\.pull_request\.head\.repo\.full_name == github\.repository \)/,
    "native device jobs run only when manually dispatched, handed prebuilt artifacts, or for a same-repository RN-preview PR",
  );
}

function assertAndroidRelayAssemblyAbiContract(libraryBuild, workflow) {
  assert.match(
    libraryBuild,
    /ndk \{\s*abiFilters "armeabi-v7a", "arm64-v8a", "x86_64"\s*\}/,
    "jazz-rn's external CMake build must filter to its three sealed relay ABIs",
  );
  assert.doesNotMatch(
    libraryBuild,
    /abiFilters[^}]*"x86"/s,
    "jazz-rn must not ask CMake to build retired 32-bit x86",
  );
  const assembly = jobSection(workflow, "android-device-acceptance");
  assert.match(
    assembly,
    /relay_abis=armeabi-v7a,arm64-v8a,x86_64[\s\S]*grep -Fx "reactNativeArchitectures=\$\{relay_abis\}" gradle\.properties[\s\S]*:app:properties \| grep -Fx "reactNativeArchitectures: \$\{relay_abis\}"[\s\S]*NODE_ENV=production \.\/gradlew -PreactNativeArchitectures="\$\{relay_abis\}" :app:assembleRelease/,
    "the installed-device build must prove and pass the effective supported ABI set at assembly",
  );
}

function assertAndroidHarnessStartupContract(driver, harness) {
  const build = harness.indexOf('execFileSync("cargo", ["build", "--quiet", ...harnessCargoArgs]');
  const spawn = harness.indexOf('spawn("cargo", ["run", "--quiet", ...harnessCargoArgs]');
  const readinessTimeout = harness.indexOf("60_000");
  assert.ok(build >= 0, "the local Core harness must be built before it is started");
  assert.ok(spawn > build, "the readiness process must start only after its Cargo build succeeds");
  assert.ok(
    readinessTimeout > spawn,
    "the 60-second readiness allowance must not include cold Cargo compilation",
  );
  assert.match(
    harness,
    /stdio: \["pipe", "pipe", "pipe"\]/,
    "harness stdout and stderr must both be retained for a bounded failure diagnostic",
  );
  assert.match(harness, /child\.once\("exit", \(code, signal\) =>/);
  assert.match(driver, /import \{ adb \} from "\.\/android-adb\.mjs"/);
  assert.match(driver, /const androidAdb = \(args\) => adb\(args, \{ serial \}\)/);
  assert.doesNotMatch(driver, /execFileSync\("adb"/);
  assert.match(driver, /androidAdb\(\["get-state"\]\)/);
  assert.match(harness, /retainHarnessOutput\(stdout, chunk\)/);
  assert.match(harness, /retainHarnessOutput\(stderr, chunk\)/);
  assert.match(harness, /JAZZ_RN_SERVER_SESSION \[redacted\]/);
  assert.match(harness, /\[redacted-token\]/);
}

function assertPackedJvmAdmissionWorkflowContract(workflow, packagingReceipt) {
  const assembly = jobSection(workflow, "android-device-acceptance");
  assert.match(
    assembly,
    /NODE_ENV=production \.\/gradlew -PreactNativeArchitectures="\$\{relay_abis\}" :app:assembleRelease[\s\S]*?export PATH="\$JAVA_HOME\/bin:\$PATH"[\s\S]*?JAZZ_REQUIRE_RN_JVM_CONTRACT=1[\s\\]+node --test --test-name-pattern='a freshly installed Expo app prebuilds the packed jazz-rn relay host' dev\/gates\/test\/jazz-rn-packaging\.test\.mjs[\s\S]*?JAZZ_DEVICE_APK=/,
    "the JDK-equipped device lane must require the packed JVM admission receipt after Gradle warms Kotlin",
  );
  assert.match(
    packagingReceipt,
    /const requireJvmAdmissionContract = process\.env\.JAZZ_REQUIRE_RN_JVM_CONTRACT === "1";/,
  );
  assert.match(
    packagingReceipt,
    /if \(requireJvmAdmissionContract && !hasJvmToolchain\)[\s\S]*?JAZZ_REQUIRE_RN_JVM_CONTRACT=1 requires both java and javac/,
    "the required JVM receipt must fail closed when its Java tools are unavailable",
  );
}

test("Android relay artifact contract keeps 32-bit x86 verifier-only", () => {
  const sources = new Map([
    [
      "artifact builder",
      fs.readFileSync(
        path.resolve(root, "../../crates/jazz-rn/scripts/build-relay-artifacts.sh"),
        "utf8",
      ),
    ],
    [
      "artifact verifier",
      fs.readFileSync(
        path.resolve(root, "../../crates/jazz-rn/scripts/verify-relay-artifacts.mjs"),
        "utf8",
      ),
    ],
    [
      "Android package metadata",
      fs.readFileSync(path.resolve(root, "../../crates/jazz-rn/android/build.gradle"), "utf8"),
    ],
    ["Android acceptance metadata", read("android/gradle.properties")],
    [
      "Android relay library build",
      fs.readFileSync(path.resolve(root, "../../crates/jazz-rn/android/build.gradle"), "utf8"),
    ],
    ["Android stage verifier", read("scripts/android-relay-stage.mjs")],
    [
      "RN dependency bootstrap",
      fs.readFileSync(path.resolve(root, "../../dev/scripts/install-jazz-rn-deps.sh"), "utf8"),
    ],
    [
      "Android device workflow",
      fs.readFileSync(
        path.resolve(root, "../../.github/workflows/rn-device-acceptance.yml"),
        "utf8",
      ),
    ],
    [
      "Android artifact workflow",
      fs.readFileSync(
        path.resolve(root, "../../.github/workflows/rn-native-artifacts.yml"),
        "utf8",
      ),
    ],
    [
      "Android publication workflow",
      fs.readFileSync(
        path.resolve(root, "../../.github/workflows/build-jazz-packages.yml"),
        "utf8",
      ),
    ],
  ]);
  for (const [name, source] of sources) {
    if (name === "artifact verifier") continue;
    assert.doesNotMatch(
      source,
      /i686-linux-android|\[x86\]|"x86\/libjazz_native_relay\.a"|,x86,|x86,x86_64/,
      `${name} must not promote 32-bit Android x86 beyond verifier-only handling`,
    );
  }
  const builder = sources.get("artifact builder");
  assert.match(builder, /\[arm64-v8a\]=aarch64-linux-android/);
  assert.match(builder, /\[armeabi-v7a\]=armv7-linux-androideabi/);
  assert.match(builder, /\[x86_64\]=x86_64-linux-android/);
  const verifier = sources.get("artifact verifier");
  assert.match(verifier, /expected\.has\("x86\/libjazz_native_relay\.a"\)/);
  assert.match(verifier, /join\(target\.root, "x86\/libjazz_native_relay\.a"\)/);
  assert.match(verifier, /\["x86"\]/);
  assert.doesNotMatch(
    builder,
    /\[x86\]=i686-linux-android/,
    "the build script must not compile a 32-bit Android x86 relay target",
  );
  assertAndroidRelayAssemblyAbiContract(
    sources.get("Android relay library build"),
    sources.get("Android device workflow"),
  );
  assert.throws(
    () =>
      assertAndroidRelayAssemblyAbiContract(
        sources.get("Android relay library build"),
        sources
          .get("Android device workflow")
          .replace(
            '-PreactNativeArchitectures="${relay_abis}" :app:assembleRelease',
            ":app:assembleRelease",
          ),
      ),
    /effective supported ABI set/,
    "the contract must reject an assembly that relies only on generated properties",
  );
});

function assertAtomicAndroidDiagnostic(fixture) {
  assert.match(fixture, /private fun writeAtomicDiagnostic\(code: String\)/);
  assert.match(fixture, /File\.createTempFile\("\.\$\{target\.name\}\."/);
  assert.match(fixture, /FileOutputStream\(temporary\)\.use/);
  assert.match(fixture, /output\.fd\.sync\(\)/);
  assert.match(fixture, /Os\.rename\(temporary\.absolutePath, target\.absolutePath\)/);
  assert.match(fixture, /temporary\.exists\(\) && !temporary\.delete\(\)/);
  assert.doesNotMatch(
    fixture,
    /resolve\("jazz-device-diagnostic\.txt"\)\.writeText\(code\)/,
    "the host must never inspect a torn direct diagnostic write",
  );
}

function extractAndroidDiagnosticCodes(fixture) {
  const body = /private val diagnosticCodes = setOf\(([\s\S]*?)\n  \)/.exec(fixture)?.[1];
  assert.ok(body, "Android fixture must declare its diagnostic allowlist");
  return [...body.matchAll(/^\s*"([^"]+)",?$/gm)].map((match) => match[1]);
}

function extractIosDiagnosticCodes(fixture) {
  const body =
    /static NSSet<NSString \*> \*JazzDeviceDiagnosticCodes\(void\) \{[\s\S]*?setWithArray:@\[([\s\S]*?)\n  \]\];/.exec(
      fixture,
    )?.[1];
  assert.ok(body, "iOS fixture must declare its diagnostic allowlist");
  return [...body.matchAll(/^\s*@"([^"]+)",?$/gm)].map((match) => match[1]);
}

function assertOrderedDiagnosticCodes(fixture, platform) {
  const actual =
    platform === "android"
      ? extractAndroidDiagnosticCodes(fixture)
      : extractIosDiagnosticCodes(fixture);
  assert.deepEqual(
    actual,
    DEVICE_DIAGNOSTIC_CODES,
    `${platform} fixture diagnostic allowlist must exactly follow the shared order`,
  );
}

function swapSubscriptionWriteStages(fixture) {
  return fixture
    .replace("same-runtime-transaction-open-failed", "__diagnostic-stage-swap__")
    .replace("same-runtime-mutation-stage-failed", "same-runtime-transaction-open-failed")
    .replace("__diagnostic-stage-swap__", "same-runtime-mutation-stage-failed");
}

function assertPublicClientSeedStages(source) {
  const stages = ["open", "subscribe", "write", "read", "publish", "core-observation", "shutdown"];
  let previous = -1;
  for (const stage of stages) {
    const marker = `markFailure("public-client-${stage}-failed")`;
    const position = source.indexOf(marker);
    assert.ok(position >= 0, `public client seed is missing its ${stage} stage`);
    assert.ok(position > previous, `public client seed stage ${stage} is out of order`);
    previous = position;
  }
  for (const pattern of [
    /markFailure\("public-client-open-failed"\);\s*const client = await openJazzClient/,
    /markFailure\("public-client-subscribe-failed"\);\s*unsubscribe = client\.db\.subscribe/,
    /markFailure\("public-client-write-failed"\);\s*try \{\s*const write = client\.db\.insert/,
    /markFailure\("public-client-read-failed"\);\s*const rows = await client\.db\.all/,
    /markFailure\("public-client-publish-failed"\);\s*if \(!\(await waitForPublication\(\(\) => observed\)\)\)/,
    /markFailure\("public-client-core-observation-failed"\);\s*boundary\?\.\("js-before-core-await"\);\s*await waitForCoreObservation\(\);/,
    /if \(completed && !failed\) markFailure\("public-client-shutdown-failed"\);\s*await finishSeedClient/,
  ]) {
    assert.match(source, pattern, "public client seed stage moved away from its native boundary");
  }
}

function isIdentifier(node, text) {
  return ts.isIdentifier(node) && node.text === text;
}

function isPropertyAccess(node, object, property) {
  return (
    node &&
    ts.isPropertyAccessExpression(node) &&
    isIdentifier(node.expression, object) &&
    node.name.text === property
  );
}

function relayReadbackFunction(source) {
  const file = api.createSourceFile("high-level-foreground.ts", source).sourceFile;
  assert.deepEqual(
    api.transpileModule(source, { fileName: "high-level-foreground.ts", reportDiagnostics: true })
      .diagnostics ?? [],
    [],
    "high-level foreground source must parse",
  );
  const matches = file.statements.filter(
    (statement) =>
      ts.isFunctionDeclaration(statement) &&
      statement.name?.text === "proveHighLevelForegroundRelayReadback",
  );
  assert.equal(
    matches.length,
    1,
    "relay readback must have exactly one named function declaration",
  );
  const fn = matches[0];
  assert.ok(fn.body, "relay readback must have a function body");
  return { file, fn };
}

function relayReadbackSlice(source) {
  const { file, fn } = relayReadbackFunction(source);
  return source.slice(fn.getStart(file), fn.end);
}

function awaitCall(expression) {
  return ts.isAwaitExpression(expression) && ts.isCallExpression(expression.expression)
    ? expression.expression
    : undefined;
}

function variableDeclaration(statement, name) {
  if (!ts.isVariableStatement(statement)) return undefined;
  return statement.declarationList.declarations.find((declaration) =>
    isIdentifier(declaration.name, name),
  );
}

/** Parse the actual TypeScript AST so comments, strings, templates, and regex
 * literals cannot stand in for executable calls. This is a fixed harness, so
 * its function body intentionally has only client creation then lifecycle;
 * the lifecycle has only public read then assertion; and finally has only
 * shutdown. */
function assertPublicClientRelayReadback(source) {
  const { fn } = relayReadbackFunction(source);
  const statements = fn.body.statements;
  assert.equal(
    statements.length,
    3,
    "relay readback function body must contain client creation, unsubscribe state, then try/finally",
  );
  const [clientStatement, unsubscribeStatement, lifecycle] = statements;
  assert.ok(
    ts.isVariableStatement(clientStatement) &&
      (clientStatement.declarationList.flags & ts.NodeFlags.Const) !== 0 &&
      clientStatement.declarationList.declarations.length === 1,
    "relay readback must create client as one const declaration",
  );
  const client = variableDeclaration(clientStatement, "client");
  assert.ok(client?.initializer, "relay readback must create a fresh public client");
  const create = awaitCall(client.initializer);
  assert.ok(
    create &&
      isIdentifier(create.expression, "openJazzClient") &&
      create.arguments.length === 1 &&
      ts.isCallExpression(create.arguments[0]) &&
      isIdentifier(create.arguments[0].expression, "clientConfig") &&
      create.arguments[0].arguments.length === 1 &&
      isIdentifier(create.arguments[0].arguments[0], "admitted"),
    "relay readback must await openJazzClient(clientConfig(admitted))",
  );
  assert.ok(
    ts.isVariableStatement(unsubscribeStatement) &&
      (unsubscribeStatement.declarationList.flags & ts.NodeFlags.Let) !== 0 &&
      variableDeclaration(unsubscribeStatement, "unsubscribe")?.initializer,
    "relay readback must retain a subscription teardown before its lifecycle",
  );

  assert.ok(
    ts.isTryStatement(lifecycle),
    "relay readback must use try/finally after client creation",
  );
  const catchStatements = lifecycle.catchClause?.block.statements;
  assert.ok(
    lifecycle.catchClause &&
      lifecycle.catchClause.variableDeclaration &&
      isIdentifier(lifecycle.catchClause.variableDeclaration.name, "error") &&
      catchStatements?.length === 2 &&
      ts.isExpressionStatement(catchStatements[0]) &&
      ts.isBinaryExpression(catchStatements[0].expression) &&
      isIdentifier(catchStatements[0].expression.left, "failed") &&
      catchStatements[0].expression.operatorToken.kind === ts.SyntaxKind.EqualsToken &&
      catchStatements[0].expression.right.kind === ts.SyntaxKind.TrueKeyword &&
      ts.isThrowStatement(catchStatements[1]) &&
      isIdentifier(catchStatements[1].expression, "error"),
    "relay readback must mark and rethrow lifecycle failures before cleanup",
  );
  assert.ok(lifecycle.finallyBlock, "relay readback must shut down in finally");
  const tryStatements = lifecycle.tryBlock.statements;
  assert.equal(
    tryStatements.length,
    6,
    "relay readback must subscribe, await initial publication, then read and assert",
  );
  const [
    titleStatement,
    observedStatement,
    subscribeStatement,
    publicationStatement,
    rowsStatement,
    assertionStatement,
  ] = tryStatements;
  assert.ok(
    ts.isVariableStatement(titleStatement) &&
      variableDeclaration(titleStatement, "title")?.initializer &&
      ts.isCallExpression(variableDeclaration(titleStatement, "title").initializer) &&
      isIdentifier(
        variableDeclaration(titleStatement, "title").initializer.expression,
        "persistedTitleForRun",
      ),
    "relay readback must derive the exact run-bound title before subscribing",
  );
  assert.ok(
    ts.isVariableStatement(observedStatement) &&
      (observedStatement.declarationList.flags & ts.NodeFlags.Let) !== 0 &&
      variableDeclaration(observedStatement, "observed")?.initializer?.kind ===
        ts.SyntaxKind.FalseKeyword,
    "relay readback must begin with an unobserved publication marker",
  );
  assert.ok(
    ts.isExpressionStatement(subscribeStatement) &&
      ts.isBinaryExpression(subscribeStatement.expression) &&
      subscribeStatement.expression.operatorToken.kind === ts.SyntaxKind.EqualsToken &&
      isIdentifier(subscribeStatement.expression.left, "unsubscribe") &&
      ts.isCallExpression(subscribeStatement.expression.right) &&
      ts.isPropertyAccessExpression(subscribeStatement.expression.right.expression) &&
      subscribeStatement.expression.right.expression.name.text === "subscribe" &&
      isPropertyAccess(subscribeStatement.expression.right.expression.expression, "client", "db"),
    "relay readback must assign its public subscription teardown",
  );
  assert.match(
    relayReadbackSlice(source),
    /unsubscribe = client\.db\.subscribe\(app\.todos, \(todos\) => \{\s*observed \|\|= todos\.some\(\(todo\) => todo\.title === title\);\s*\}\);\s*if \(!\(await waitForPublication\(\(\) => observed\)\)\)/,
    "relay readback must await the exact run-bound subscription publication before reading",
  );
  assert.ok(
    ts.isIfStatement(publicationStatement),
    "relay readback must reject a missing bounded publication",
  );
  assert.ok(
    ts.isVariableStatement(rowsStatement) &&
      (rowsStatement.declarationList.flags & ts.NodeFlags.Const) !== 0 &&
      rowsStatement.declarationList.declarations.length === 1,
    "relay readback must bind rows as one const declaration",
  );
  const rows = variableDeclaration(rowsStatement, "rows");
  assert.ok(rows?.initializer, "relay readback must bind rows from a public read");
  const read = awaitCall(rows.initializer);
  assert.ok(
    read &&
      ts.isPropertyAccessExpression(read.expression) &&
      read.expression.name.text === "all" &&
      isPropertyAccess(read.expression.expression, "client", "db") &&
      read.arguments.length === 1 &&
      isPropertyAccess(read.arguments[0], "app", "todos"),
    "relay readback must await client.db.all(app.todos) into rows",
  );

  assert.ok(
    ts.isExpressionStatement(assertionStatement) &&
      ts.isCallExpression(assertionStatement.expression) &&
      isIdentifier(assertionStatement.expression.expression, "assertPersistedTitleForRun"),
    "relay readback must immediately assert its public rows",
  );
  const assertion = assertionStatement;
  const call = assertion.expression;
  assert.equal(
    call.arguments.length,
    2,
    "persisted-title assertion must receive rows and run nonce",
  );
  const [titles, nonce] = call.arguments;
  assert.ok(
    ts.isCallExpression(titles) &&
      isPropertyAccess(titles.expression, "rows", "map") &&
      titles.arguments.length === 1 &&
      ts.isArrowFunction(titles.arguments[0]) &&
      titles.arguments[0].parameters.length === 1 &&
      isIdentifier(titles.arguments[0].parameters[0].name, "row") &&
      isPropertyAccess(titles.arguments[0].body, "row", "title") &&
      isIdentifier(nonce, "runNonce"),
    "relay readback must derive the persisted-title assertion from rows.map(row => row.title) and runNonce",
  );

  assert.equal(
    lifecycle.finallyBlock.statements.length,
    1,
    "relay readback finally must preserve failures while retiring its subscription and client",
  );
  const [cleanup] = lifecycle.finallyBlock.statements;
  assert.ok(
    ts.isExpressionStatement(cleanup) &&
      awaitCall(cleanup.expression)?.arguments.length === 3 &&
      isIdentifier(awaitCall(cleanup.expression)?.expression, "finishSeedClient") &&
      isIdentifier(awaitCall(cleanup.expression)?.arguments[0], "unsubscribe") &&
      ts.isArrowFunction(awaitCall(cleanup.expression)?.arguments[1]) &&
      isIdentifier(awaitCall(cleanup.expression)?.arguments[2], "failed"),
    "relay readback must await failure-preserving subscription and client cleanup",
  );
  assert.ok(
    client.pos < subscribeStatement.pos,
    "public client creation must precede subscription",
  );
  assert.ok(subscribeStatement.pos < rows.pos, "subscription publication must precede public read");
  assert.ok(rows.pos < assertion.pos, "public read must precede the persisted-title assertion");
  assert.ok(assertion.pos < cleanup.pos, "persisted-title assertion must precede final cleanup");
}

test("Android fixture BuildConfig fields and package registration remain compile-shaped", () => {
  const gradle = read("android/app/build.gradle");
  const fixture = read(
    "android/app/src/main/java/dev/jazz/rndeviceacceptance/JazzDeviceFixtureModule.kt",
  );
  assert.equal(
    fixture,
    read("native/android/JazzDeviceFixtureModule.kt"),
    "the checked-in Android host fixture must match the prebuild template",
  );
  const registration = read(
    "android/app/src/main/java/dev/jazz/rndeviceacceptance/JazzDeviceFixturePackage.kt",
  );
  const host = read("android/app/src/main/java/dev/jazz/rndeviceacceptance/MainApplication.kt");
  assert.doesNotMatch(gradle, /JAZZ_DEVICE_SCHEMA_JSON|JAZZ_DEVICE_APP_ID/);
  assert.match(registration, /class JazzDeviceFixturePackage : ReactPackage/);
  assert.match(registration, /listOf\(JazzDeviceFixtureModule\(context\)\)/);
  assert.match(host, /add\(JazzDeviceFixturePackage\(\)\)/);
  assert.match(fixture, /Build\.FINGERPRINT/);
  assert.match(fixture, /@ReactMethod fun edgeEndpoint/);
  assert.match(fixture, /jazzDeviceEdgeEndpoint/);
  assert.match(
    fixture,
    /uri.rawUserInfo == null && uri.rawQuery == null && uri.rawFragment == null/,
  );
  const forbidden =
    /JazzRelayBridge|TrustedRelayScopeConfig|admitTrustedScope|JazzRelayTrustedAdmission|jazzDeviceBearer/;
  assert.doesNotMatch(fixture, forbidden);
  assert.throws(
    () => assert.doesNotMatch(fixture + "JazzRelayTrustedAdmission", forbidden),
    /expected to not match/,
    "host must not regain a second account admission implementation",
  );
  assert.match(fixture, /jazzDeviceRunNonce/);
  assert.match(fixture, /applicationInfo\.sourceDir/);
  assert.match(fixture, /MessageDigest\.getInstance\("SHA-256"\)/);
  assert.match(fixture, /@ReactMethod fun recordReceipt/);
  assert.match(fixture, /jazz-device-receipt\.ndjson/);
  assert.match(fixture, /@ReactMethod fun recordDiagnostic/);
  assert.match(fixture, /require\(code in diagnosticCodes\)/);
  for (const candidate of [fixture, read("native/android/JazzDeviceFixtureModule.kt")]) {
    assertOrderedDiagnosticCodes(candidate, "android");
    assert.throws(
      () => assertOrderedDiagnosticCodes(swapSubscriptionWriteStages(candidate), "android"),
      /must exactly follow the shared order/,
      "swapping two codes must fail even when generated and checked-in fixtures agree",
    );
  }
  assert.match(fixture, /jazz-device-diagnostic\.txt/);
  assert.match(fixture, /Log\.e\("JazzDeviceAcceptance", code\)/);
  assertAtomicAndroidDiagnostic(fixture);
  // A tempting direct write makes a timeout expose torn bytes. This plant
  // proves the contract rejects it even though the rest of the fixture stays
  // compile-shaped.
  assert.throws(
    () =>
      assertAtomicAndroidDiagnostic(
        fixture.replace(
          "writeAtomicDiagnostic(code)",
          'reactApplicationContext.cacheDir.resolve("jazz-device-diagnostic.txt").writeText(code)',
        ),
      ),
    /torn direct diagnostic write/,
  );
  assert.doesNotMatch(fixture, /jazzDeviceBuildFingerprint/);
});

test("native relay reserves platform-owned storage roots before session wiring", () => {
  const android = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/android/src/main/java/com/jazzrn/JazzRelayBridge.kt"),
    "utf8",
  );
  const ios = fs.readFileSync(path.resolve(root, "../../crates/jazz-rn/ios/JazzRelay.mm"), "utf8");
  assert.match(android, /context\.noBackupFilesDir/);
  assert.match(android, /nativeRelayStorageRoot/);
  assert.match(ios, /NSApplicationSupportDirectory/);
  assert.match(ios, /JazzRelayStorageRoot/);
});

test("both platform session wrappers delegate one authenticated socket owner to Rust", () => {
  const android = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/android/src/main/java/com/jazzrn/JazzRelayBridge.kt"),
    "utf8",
  );
  const ios = fs.readFileSync(path.resolve(root, "../../crates/jazz-rn/ios/JazzRelay.mm"), "utf8");
  // The host lives in lib.rs and the SQLite engine and socket worker in relay.rs.
  const relay = ["lib.rs", "relay.rs"]
    .map((file) =>
      fs.readFileSync(path.resolve(root, "../../crates/jazz-native-relay/src", file), "utf8"),
    )
    .join("\n");
  for (const wrapper of [android, ios]) {
    assert.match(wrapper, /shared Rust socket worker/);
    assert.doesNotMatch(wrapper, /WebSocketTransport|NativeWebSocketConnector/);
  }
  // Account handoff prepares replacement resources before stopping the old
  // worker, then activates the same Rust-owned worker after publication.
  assert.match(relay, /NativeRelaySocketWorker::prepare_with_connector\(/);
  assert.match(relay, /worker\._worker\.activate\(\)/);
  assert.match(relay, /native relay sockets require an ordinary non-SYSTEM user session/);
  assert.match(relay, /private_socket_sessions\.remove/);
});

test("iOS receipt fixture needs no separate Jazz native admission header", () => {
  const podspec = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/JazzRn.podspec"),
    "utf8",
  );
  const fixture = read("native/ios/JazzDeviceFixture.mm");
  assert.match(podspec, /s\.name\s+=\s+"JazzRn"/);
  assert.match(podspec, /s\.source_files\s+=\s+"ios\/\*\*\/\*\.\{h,m,mm,swift\}"/);
  assert.doesNotMatch(fixture, /#import <JazzRn\/JazzRelay\.h>/);
  assert.doesNotMatch(fixture, /JazzNativeRelay\/JazzRelay\.h/);
  assert.equal(
    fixture,
    read("ios/JazzDeviceFixture.mm"),
    "the checked-in iOS host fixture must match the prebuild template",
  );
});

test("Android acceptance reads only bounded receipt and allowlisted diagnostic tags", () => {
  const driver = read("scripts/run-android.mjs");
  const fixture = read("native/android/JazzDeviceFixtureModule.kt");
  const harness = read("scripts/server-session-harness.mjs");
  assertAndroidHarnessStartupContract(driver, harness);
  // A planted return to `cargo run` in place of the explicit build puts cold
  // compilation back inside the quiet readiness window. The structural receipt
  // must reject that regression before an Android runner spends a minute with
  // no useful process output.
  assert.throws(
    () =>
      assertAndroidHarnessStartupContract(
        driver,
        harness.replace(
          'execFileSync("cargo", ["build", "--quiet", ...harnessCargoArgs]',
          'execFileSync("cargo", ["run", "--quiet", ...harnessCargoArgs]',
        ),
      ),
    /must be built before it is started/,
  );
  assert.match(harness, /rn_server_session_harness/);
  assert.match(driver, /host: "10\.0\.2\.2"/);
  // Devices reach Jazz through the app's backend, never Core directly.
  assert.match(harness, /http:\/\/\$\{host\}:\$\{backend\.port\}\$\{backend\.basePath\}/);
  assert.match(harness, /device-backend\.mjs/);
  for (const input of ["jazzDeviceEdgeEndpoint"]) {
    assert.match(driver, new RegExp(`"${input}"`));
    assert.match(fixture, new RegExp(`"${input}"`));
  }
  assert.doesNotMatch(driver, /console\.log\([^)]*bearer/i);
  assert.match(
    driver,
    /"logcat",[\s\S]*"-d",[\s\S]*"-v",[\s\S]*"threadtime",[\s\S]*"ReactNativeJS:I",[\s\S]*"JazzDeviceAcceptance:E",[\s\S]*"\*:S"/,
  );
  assert.doesNotMatch(driver, /androidAdb\(\["logcat", "-d"\]\)/);
  assert.match(driver, /androidAdb\(\["logcat", "-c"\]\)/);
  assert.ok(
    driver.indexOf('androidAdb(["logcat", "-c"])') <
      driver.indexOf('"dev.jazz.rndeviceacceptance\/.MainActivity"'),
    "each launched phase must clear stale log diagnostics before starting its app process",
  );
  assert.match(driver, /androidAcceptanceFailure\("invalid-receipt", phase, output\)/);
  assert.match(driver, /androidAcceptanceFailure\("timeout", phase, output\)/);
});

test("each native JSI runtime owns an independent foreground lease", () => {
  const androidBridge = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/android/cpp-relay.cpp"),
    "utf8",
  );
  const iosBridge = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/ios/JazzRelay.mm"),
    "utf8",
  );
  // Android's Kotlin wrapper already allocates a runtime token. This receipt
  // fails if JNI silently drops it and returns to one host-global lease.
  assert.match(androidBridge, /ForegroundRuntimeKey = std::pair<jazz_native_relay_host \*, jlong>/);
  assert.match(androidBridge, /nativeForegroundBindingsInstaller\([\s\S]*jlong runtime_token\)/);
  assert.match(
    androidBridge,
    /foregroundInstallation\(relay_host, runtime_token, callInvoker, storageRoot\)/,
  );
  assert.match(androidBridge, /foreground_installations\.find\(\{relay_host, runtime_token\}\)/);
  assert.doesNotMatch(
    androidBridge,
    /std::unordered_map<jazz_native_relay_host \*, std::shared_ptr<ForegroundRuntimeInstallation>>/,
  );
  // iOS uses an opaque, monotonically allocated runtime token instead of an
  // Objective-C pointer identity. A pointer can be recycled after teardown;
  // the token is never reused and is also checked by the native lease. A
  // planted process-global `foregroundRuntimeLease` would make either bridge
  // teardown kill its sibling and fails this source/device-host receipt.
  assert.match(iosBridge, /static uint64_t nextForegroundRuntimeToken = 1/);
  assert.match(iosBridge, /std::unordered_map<uint64_t, ForegroundRuntimeInstallation>/);
  assert.match(iosBridge, /foregroundRuntimeLeases\.find\(runtimeToken\)/);
  assert.match(iosBridge, /foregroundRuntimeLeases\.erase\(found\)/);
  assert.doesNotMatch(iosBridge, /std::unordered_map<JazzRelay \*, ForegroundRuntimeInstallation>/);
  assert.doesNotMatch(
    iosBridge,
    /static std::shared_ptr<jazz::rn::ForegroundRuntimeLease> foregroundRuntimeLease/,
  );
});

test("foreground wake lifecycle clears native callbacks before close or runtime revocation", () => {
  const foregroundRuntime = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/native/foreground-runtime.cpp"),
    "utf8",
  );
  // A CallInvoker task may already be queued when the JS alias closes. The
  // registration must first become inactive, clear the Rust callback, and the
  // delayed task must re-check active state before it looks up JS values.
  assert.match(foregroundRuntime, /active_ = false;[\s\S]*pending_ = false;/);
  assert.match(
    foregroundRuntime,
    /jazz_native_relay_host_lease_set_foreground_wake_callback\([\s\S]*nullptr, nullptr\)/,
  );
  assert.match(
    foregroundRuntime,
    /if \(!active_ \|\| \(!pending_ && !pendingEncryptionState_\)\) return;/,
  );
  assert.match(foregroundRuntime, /if \(kind == kWakeCancelled\) \{[\s\S]*active_ = false;/);
  assert.match(foregroundRuntime, /catch \(\.\.\.\) \{[\s\S]*scheduled_ = false;/);
  // Native handle close/revoke reaches the same clear-before-free operation;
  // a late callback cannot retain a stale JSI function or escape as unhandled.
  assert.match(foregroundRuntime, /wake_->deactivateAndClear\(lease_->nativeLease\(\)\);/);
  assert.match(foregroundRuntime, /wake_->removeCallback\(runtime\);/);
});

test("post-commit wake tracing is private, default-off, and enabled only for B", () => {
  const foregroundRuntime = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/native/foreground-runtime.cpp"),
    "utf8",
  );
  // The foreground factory adapter is the host-neutral half of the relay.
  const relayAdapter = fs.readFileSync(
    path.resolve(root, "../../crates/jazz-rn/src/foreground-host.ts"),
    "utf8",
  );
  const receipt = read("src/foreground-byte-abi.ts");

  assert.match(foregroundRuntime, /bool traceEnabled_\{false\};/);
  assert.match(foregroundRuntime, /void setTraceEnabled\(bool enabled\) noexcept/);
  assert.match(foregroundRuntime, /if \(enabled\) traceForegroundWake\("enabled"\);/);
  assert.match(foregroundRuntime, /traceRejected = "foreground-mismatch"/);
  assert.match(foregroundRuntime, /traceRejected = "inactive"/);
  assert.match(foregroundRuntime, /if \(property == "setWakeTrace"\)/);
  assert.match(relayAdapter, /setWakeTrace\?\(enabled: boolean\): void;/);
  assert.match(relayAdapter, /typeof foreground\.setWakeTrace === "function"/);
  assert.match(
    receipt,
    /onPostCommitWakeArmed[\s\S]*openScopeForeground\(factory, capability\)[\s\S]*while \(openedB\.consumeWake\(\)\)[\s\S]*setWakeTraceBestEffort\(openedB, true\);[\s\S]*markFailure\("same-runtime-write-failed"\)/,
  );
  assert.match(
    receipt,
    /finally \{\s+try \{\s+setWakeTraceBestEffort\(openedB, false\);[\s\S]*a\.close\(\);[\s\S]*b\.close\(\);/,
  );
  assert.doesNotMatch(receipt, /openedA\.setWakeTrace/);
});

test("Expo config plugin describes the real iOS receipt boundary without claiming TODO scenarios", () => {
  const plugin = read("plugins/with-jazz-device-fixture.cjs");
  assert.doesNotMatch(plugin, /JAZZ_DEVICE_SCHEMA_JSON/);
  assert.match(plugin, /label-gated iOS simulator workflow/);
  assert.match(plugin, /requires its linked/);
  assert.match(plugin, /ABI\/admission receipt/);
  assert.match(plugin, /Multi-peer acceptance remains TODO \(#2291\)/);
  assert.doesNotMatch(plugin, /this workflow is source-only/);
});

test("RN packaging and public docs describe the proven RN boundary semantically", () => {
  const packageReadme = prose(
    fs.readFileSync(path.resolve(root, "../../crates/jazz-rn/README.md"), "utf8"),
  );
  const installGuide = prose(
    fs.readFileSync(path.resolve(root, "../../docs/content/docs/setup/react-native.mdx"), "utf8"),
  );
  const spec = prose(
    fs.readFileSync(path.resolve(root, "../../crates/jazz/SPEC/19_native_relays.md"), "utf8"),
  );
  assertCurrentRnBoundary(packageReadme, installGuide, spec);

  // Plant the tempting but false extrapolation from two aliases in one JSI
  // runtime to two physical runtimes. The semantic receipt must reject it.
  assert.throws(
    () =>
      assertCurrentRnBoundary(
        packageReadme.replace("two physical JSI runtimes", "two aliases in one JSI runtime"),
        installGuide,
        spec,
      ),
    /same-runtime alias coverage/i,
  );
});

test("device fixture does not import internal jazz-tools relay-frame types", () => {
  const fixture = read("src/native-fixture.ts");
  assert.doesNotMatch(fixture, /NativeRelay(?:Capability|Executor)/);
  assert.match(fixture, /executor: \{ execute: executeNativeRelayCommand \}/);
});

test("protocol receipt builds its workspace API prerequisites from clean outputs", () => {
  const acceptancePackage = JSON.parse(read("package.json"));
  const jazzToolsPackage = JSON.parse(
    fs.readFileSync(path.resolve(root, "../../packages/jazz-tools/package.json"), "utf8"),
  );
  const protocol = acceptancePackage.scripts["test:protocol"];
  const workspacePrerequisites = acceptancePackage.scripts["build:workspace-prerequisites"];
  const prerequisites = "pnpm build:workspace-prerequisites";

  // `jazz-tools/react-native` is a generated public entrypoint. The receipt
  // must create it itself rather than accidentally relying on artifacts left
  // by another root Turbo task or an earlier CI step. The RN public entry is
  // TypeScript-only: it must not pull in the browser worker/WASM bundle.
  assert.match(
    protocol,
    new RegExp(`^${prerequisites.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")} && `),
  );
  assert.equal(
    workspacePrerequisites,
    "pnpm --filter jazz-tools build:react-native && pnpm --filter jazz-rn build",
    "the receipt must stage the narrow RN public entrypoint, not Jazz Tools' browser/WASM build",
  );
  assert.equal(jazzToolsPackage.scripts["build:react-native"], "tsc --project tsconfig.json");
  assert.doesNotMatch(
    jazzToolsPackage.scripts["build:react-native"],
    /bundle-broker-worker|jazz-wasm/,
  );

  // Plant the former stale-artifact shortcut: skipping the prerequisite stage
  // must not satisfy the receipt, even though a developer's checkout may
  // happen to retain `dist/react-native` from an earlier build.
  assert.throws(
    () =>
      assert.match(
        protocol.replace("pnpm build:workspace-prerequisites && ", ""),
        /workspace-prerequisites/,
      ),
    /workspace-prerequisites/,
  );
  assert.throws(
    () =>
      assert.match(
        workspacePrerequisites.replace("jazz-tools build:react-native", "jazz-tools build"),
        /jazz-tools build:react-native/,
      ),
    /jazz-tools build:react-native/,
    "a planted full browser/WASM build must fail the RN-only prerequisite contract",
  );
});

test("the React Native public entrypoint cannot reach the browser WASM loader", () => {
  // React Native's runtime source is a thin wrapper over the runtime source it
  // shares with other native hosts (NitroUI): both must stay free of the
  // browser runtime, and the shared one carries the memory refusal.
  const wrapperSource = fs.readFileSync(
    path.resolve(root, "../../packages/jazz-tools/src/react-native/runtime-source.ts"),
    "utf8",
  );
  const runtimeSource = fs.readFileSync(
    path.resolve(root, "../../packages/jazz-tools/src/native-host/runtime-source.ts"),
    "utf8",
  );
  const browserRuntimeLoader = fs.readFileSync(
    path.resolve(root, "../../packages/jazz-tools/src/runtime/default-runtime-source.ts"),
    "utf8",
  );

  // Metro resolves the complete static module graph while bundling. A fallback
  // which only *executes* in a memory configuration still makes the native
  // package depend on the browser `jazz-wasm` artifact. RN intentionally has
  // one runtime: the installed native relay.
  const assertNoBrowserRuntime = (source) => {
    assert.doesNotMatch(source, /^\s*import[^\n]*DefaultRuntimeSource/m);
    assert.doesNotMatch(source, /^\s*import[^\n]*wasm-loader/m);
    assert.doesNotMatch(source, /^\s*import[^\n]*jazz-wasm/m);
    assert.match(source, /REACT_NATIVE_MEMORY_RUNTIME_UNSUPPORTED_ERROR/);
  };
  assertNoBrowserRuntime(runtimeSource);
  assert.doesNotMatch(wrapperSource, /^\s*import[^\n]*DefaultRuntimeSource/m);
  assert.doesNotMatch(wrapperSource, /^\s*import[^\n]*wasm-loader/m);
  assert.doesNotMatch(wrapperSource, /^\s*import[^\n]*jazz-wasm/m);
  assert.match(wrapperSource, /from "\.\.\/native-host\/runtime-source\.js"/);
  assert.match(browserRuntimeLoader, /wasm-loader/);

  // Plant the historical fallback. The receipt must fail rather than relying
  // on a successful TypeScript build to notice Metro's transitive resolution.
  assert.throws(
    () =>
      assertNoBrowserRuntime(
        `${runtimeSource}\nimport { DefaultRuntimeSource } from "../runtime/default-runtime-source.js";`,
      ),
    /DefaultRuntimeSource/,
  );
});

function emittedRelativeModuleGraph(entry, sourceOverrides = new Map()) {
  const pending = [entry];
  const visited = new Map();
  const staticSpecifiers =
    /(?:^|\n)\s*(?:import|export)\s+(?:[^"'\n]*?\s+from\s+)?["']([^"']+)["']/g;
  const dynamicSpecifiers = /\bimport\(\s*["']([^"']+)["']\s*\)/g;

  while (pending.length > 0) {
    const file = pending.pop();
    if (!file || visited.has(file)) continue;
    const source = sourceOverrides.get(file) ?? fs.readFileSync(file, "utf8");
    visited.set(file, source);
    // Reject a forbidden runtime edge before exploring its native dependencies.
    // Source-only RN builds deliberately do not emit Node/WASM fingerprints;
    // their absence must not mask the planted browser-barrel regression.
    assertEmittedRnGraphHasNoBrowserWasm(new Map([[file, source]]));
    for (const matcher of [staticSpecifiers, dynamicSpecifiers]) {
      matcher.lastIndex = 0;
      for (const match of source.matchAll(matcher)) {
        const specifier = match[1];
        if (!specifier?.startsWith(".")) continue;
        const target = path.resolve(path.dirname(file), specifier);
        assert.equal(fs.existsSync(target), true, `emitted relative module must exist: ${target}`);
        pending.push(target);
      }
    }
  }
  return visited;
}

function assertEmittedRnGraphHasNoBrowserWasm(graph) {
  const names = [...graph.keys()].map((file) => file.replaceAll("\\", "/"));
  assert.equal(
    names.some((file) => /\/runtime\/(?:wasm-loader|default-runtime-source)\.js$/.test(file)),
    false,
    "the emitted RN graph must not reach browser/Node runtime loading",
  );
  assert.equal(
    [...graph.values()].some((source) => /(?:from\s*|import\()\s*["']jazz-wasm["']/.test(source)),
    false,
    "the emitted RN graph must not mention the browser WASM package",
  );
}

test("the emitted React Native graph cannot reach browser WASM through barrel exports", () => {
  const entry = path.resolve(root, "../../packages/jazz-tools/dist/react-native/index.js");
  const graph = emittedRelativeModuleGraph(entry);
  assertEmittedRnGraphHasNoBrowserWasm(graph);

  // Plant the former `../index.js` re-export. This follows the emitted barrel
  // graph, unlike a direct source-import scan, and must discover its WASM
  // loader through runtime/index.
  const barrel = fs.readFileSync(entry, "utf8");
  const planted = new Map([[entry, `${barrel}\nexport * from "../index.js";\n`]]);
  assert.throws(
    () => assertEmittedRnGraphHasNoBrowserWasm(emittedRelativeModuleGraph(entry, planted)),
    /browser\/Node runtime loading|browser WASM package/,
  );
});

test("process-restart acceptance has two disjoint, host-terminated phases", () => {
  const androidDriver = read("scripts/run-android.mjs");
  const iosDriver = read("scripts/run-ios.mjs");
  const app = read("App.tsx");
  const highLevelForeground = read("src/high-level-foreground.ts");
  const scenarios = read("src/scenarios.ts");
  const androidFixture = read("native/android/JazzDeviceFixtureModule.kt");
  const iosFixture = read("native/ios/JazzDeviceFixture.mm");

  for (const driver of [androidDriver, iosDriver]) {
    assert.match(driver, /launchAndAssert\("seed"\)/);
    assert.match(driver, /launchAndAssert\("verify"\)/);
    assert.match(driver, /scenariosForAcceptancePhase\(phase\)/);
  }
  assert.match(androidDriver, /am", "force-stop", "dev\.jazz\.rndeviceacceptance/);
  assert.match(iosDriver, /simctl\(\["terminate", udid, "dev\.jazz\.rndeviceacceptance"\]\)/);
  assert.match(scenarios, /phase === "verify"\s*\?\s*scenario\.scenario === "reopen"/);
  // The restart assertion must cross the public RN API. A byte-level `all`
  // after re-admission only proves the host transport; it does not prove a
  // fresh application can start, select its foreground runtime, and decode a
  // persisted row through `openJazzClient`.
  assert.match(app, /await proveHighLevelForegroundRestart\(reopened, receipt\.runNonce\)/);
  assert.match(
    app,
    /seedHighLevelForegroundRuntime\(\s*scopeA,\s*receipt\.runNonce,\s*markFailure,\s*waitForNativeCoreObservation,\s*recordNativeSeedBoundary,\s*reportPublicClientWriteFailure,?\s*\)/,
  );
  // Before the driver ends the seed process, a separately opened public
  // foreground must read the run-bound row. This prevents the restart claim
  // from depending solely on the writer's in-memory foreground preview.
  assert.match(
    app,
    /markFailure\("public-client-relay-readback-failed"\);\s*await proveHighLevelForegroundRelayReadback\(scopeA, receipt\.runNonce\)/,
  );
  assert.match(highLevelForeground, /openJazzClient\(clientConfig\(admitted\)\)/);
  assert.match(highLevelForeground, /client\.db\.all\(app\.todos\)/);
  assert.match(highLevelForeground, /assertPersistedTitleForRun/);
  assertPublicClientRelayReadback(highLevelForeground);
  const relayReadback = relayReadbackSlice(highLevelForeground);
  const plantedRelayReadback = highLevelForeground.replace(
    relayReadback,
    relayReadback.replace(
      "const rows = await client.db.all(app.todos);",
      "const rows = [{ title: persistedTitleForRun(runNonce) }];",
    ),
  );
  assert.throws(() => assertPublicClientRelayReadback(plantedRelayReadback), /client\.db\.all/);
  for (const decoy of [
    "// const rows = await client.db.all(app.todos);",
    "/* const rows = await client.db.all(app.todos); */",
    'const decoy = "const rows = await client.db.all(app.todos);";',
    "const decoy = `const rows = await client.db.all(app.todos);`;",
    "const decoy = /const rows = await client\\.db\\.all\\(app\\.todos\\);/;",
  ]) {
    const maskedReadback = highLevelForeground.replace(
      relayReadback,
      relayReadback.replace(
        "const rows = await client.db.all(app.todos);",
        `const rows = [{ title: persistedTitleForRun(runNonce) }]; ${decoy}`,
      ),
    );
    assert.throws(
      () => assertPublicClientRelayReadback(maskedReadback),
      /client\.db\.all|subscribe, await initial publication, then read and assert/,
      `masked relay readback must not accept ${decoy}`,
    );
  }
  for (const mutation of [
    "Object.assign(rows, { map: () => [] });",
    "rows = [];",
    "rows.map = () => [];",
  ]) {
    const mutatedRows = highLevelForeground.replace(
      relayReadback,
      relayReadback.replace(
        "assertPersistedTitleForRun(",
        `${mutation}\n    assertPersistedTitleForRun(`,
      ),
    );
    assert.throws(
      () => assertPublicClientRelayReadback(mutatedRows),
      /subscribe, await initial publication, then read and assert/,
      `relay readback must reject an intervening rows mutation: ${mutation}`,
    );
  }
  const preTryMutation = highLevelForeground.replace(
    relayReadback,
    relayReadback.replace(
      "try {",
      "Object.assign(client.db, { all: async () => [{ title: persistedTitleForRun(runNonce) }] });\n  try {",
    ),
  );
  assert.throws(
    () => assertPublicClientRelayReadback(preTryMutation),
    /function body must contain client creation, unsubscribe state, then try\/finally/,
    "relay readback must reject a fake public-read mutation before try",
  );
  const postTryMutation = highLevelForeground.replace(
    relayReadback,
    `${relayReadback.slice(0, -1)}\n  void client;\n}`,
  );
  assert.throws(
    () => assertPublicClientRelayReadback(postTryMutation),
    /function body must contain client creation, unsubscribe state, then try\/finally/,
    "relay readback must reject even a post-try no-op",
  );
  const swallowedFailure = highLevelForeground.replace(
    relayReadback,
    relayReadback.replace("    failed = true;\n    throw error;", ""),
  );
  assert.throws(
    () => assertPublicClientRelayReadback(swallowedFailure),
    /must mark and rethrow lifecycle failures before cleanup/,
    "relay readback must reject an empty catch that hides read or assertion failures",
  );
  const leakedSubscription = highLevelForeground.replace(
    relayReadback,
    relayReadback.replace(
      "    await finishSeedClient(unsubscribe, () => client.shutdown(), failed);",
      "    await client.shutdown();",
    ),
  );
  assert.throws(
    () => assertPublicClientRelayReadback(leakedSubscription),
    /failure-preserving subscription and client cleanup/,
    "relay readback must retire its propagation subscription after failure or success",
  );
  assertPublicClientSeedStages(highLevelForeground);
  for (const stage of [
    "open",
    "subscribe",
    "write",
    "read",
    "publish",
    "core-observation",
    "shutdown",
  ]) {
    assert.throws(
      () =>
        assertPublicClientSeedStages(
          highLevelForeground.replace(`markFailure("public-client-${stage}-failed")`, "void 0"),
        ),
      new RegExp(`missing its ${stage} stage|moved away`),
    );
  }
  const misorderedStages = highLevelForeground
    .replace(
      'markFailure("public-client-write-failed")',
      'markFailure("public-client-TEMP-failed")',
    )
    .replace(
      'markFailure("public-client-read-failed")',
      'markFailure("public-client-write-failed")',
    )
    .replace(
      'markFailure("public-client-TEMP-failed")',
      'markFailure("public-client-read-failed")',
    );
  assert.throws(() => assertPublicClientSeedStages(misorderedStages), /stage read is out of order/);
  assert.match(app, /\{\s*contains: \["a"\],\s*excludes: \["b"\],?\s*\}/);
  assert.match(app, /\{\s*contains: \["b"\],\s*excludes: \["a"\],?\s*\}/);
  assert.match(app, /\{\s*write: "a",\s*contains: \["a"\],\s*excludes: \["b"\],?\s*\}/);
  assert.match(app, /\{\s*write: "b",\s*contains: \["b"\],\s*excludes: \["a"\],?\s*\}/);
  assert.match(androidFixture, /@ReactMethod fun acceptancePhase/);
  assert.match(androidFixture, /jazzDeviceAcceptancePhase/);
  assert.match(iosFixture, /RCT_REMAP_METHOD\(acceptancePhase/);
  assert.match(iosFixture, /-JazzDeviceAcceptancePhase/);
});

test("device acceptance is a registered, narrowly scoped pnpm workspace package", () => {
  const workspace = fs.readFileSync(path.resolve(root, "../../pnpm-workspace.yaml"), "utf8");
  const lockfile = fs.readFileSync(path.resolve(root, "../../pnpm-lock.yaml"), "utf8");
  const rootPackage = fs.readFileSync(path.resolve(root, "../../package.json"), "utf8");
  const turbo = fs.readFileSync(path.resolve(root, "../../turbo.json"), "utf8");

  assert.match(workspace, /^  - dev\/rn-device-acceptance$/m);
  assert.match(lockfile, /^  dev\/rn-device-acceptance:/m);
  // Registration installs Expo dependencies. Ordinary workspace builds and
  // tests must leave device work to the explicit verify and device scripts.
  assert.doesNotMatch(rootPackage, /rn-device-acceptance/);
  assert.deepEqual(JSON.parse(turbo).tasks["rn-device-acceptance#build"].dependsOn, []);
  const cwd = path.resolve(root, "../..");
  const buildGraph = JSON.parse(
    execFileSync(
      "pnpm",
      ["exec", "turbo", "run", "build", "--filter=rn-device-acceptance", "--dry-run=json"],
      { cwd, encoding: "utf8" },
    ),
  );
  assert.deepEqual(
    buildGraph.tasks.find((task) => task.taskId === "rn-device-acceptance#build")?.dependencies,
    [],
  );
  const args = JSON.parse(rootPackage).scripts.test.split(" ");
  args.splice(args.indexOf("run") + 1, 0, "--dry-run", "--json");
  const { plan } = JSON.parse(execFileSync("pnpm", ["exec", ...args], { cwd, encoding: "utf8" }));
  assert.ok(Object.keys(plan).length > 0);
  assert.ok(
    Object.values(plan).every(
      (task) => task.name === "test" && task.package !== "dev/rn-device-acceptance",
    ),
  );
});

test("Android bootstrap rejects corrupt pinned archives before extraction", () => {
  const bootstrap = read("scripts/bootstrap-android.sh");
  assert.match(bootstrap, /verify-pinned-archive\.sh/);
  assert.match(bootstrap, /refusing corrupt cached Android bootstrap archive/);
  assert.match(bootstrap, /OpenJDK17U-jdk_x64_linux_hotspot_17\.0\.16_8\.tar\.gz/);
  assert.match(bootstrap, /commandlinetools-linux-13114758_latest\.zip/);
  assert.match(bootstrap, /android-ndk-r27b-linux\.zip/);
  assert.match(bootstrap, /33e16af1a6bbabe12cad54b2117085c07eab7e4fa67cdd831805f0e94fd826c1/);
  assert.match(bootstrap, /\.jazz-pinned-sha256/);
  assert.match(bootstrap, /cargo-ndk" --version/);
});

test("dispatch device workflow uses Blacksmith KVM while source jobs remain cheap", () => {
  const workflow = fs.readFileSync(
    path.join(root, "../../.github/workflows/rn-device-acceptance.yml"),
    "utf8",
  );
  assert.match(
    workflow,
    /android-device-acceptance:[\s\S]*runs-on: blacksmith-16vcpu-ubuntu-2404[\s\S]*Grant the runner user access to KVM[\s\S]*setfacl -m "u:\$\{USER\}:rw" \/dev\/kvm/,
  );
  assert.match(workflow, /android-source-scaffold:[\s\S]*runs-on: blacksmith-4vcpu-ubuntu-2404/);
  assert.match(workflow, /ios-source-scaffold:[\s\S]*runs-on: blacksmith-6vcpu-macos-15/);
  assert.match(workflow, /\[\[ -r \/dev\/kvm && -w \/dev\/kvm \]\]/);
  assert.match(
    workflow,
    /PATH="\$cache\/cargo\/bin:\$cache\/sdk\/cmdline-tools\/latest\/bin:\$cache\/sdk\/platform-tools:\$cache\/sdk\/emulator:\$PATH"/,
  );
  assert.match(workflow, /scripts\/boot-android-emulator\.sh/);
  assert.doesNotMatch(workflow, /adb wait-for-device/);
  assert.match(workflow, /android-device-acceptance:[\s\S]*timeout-minutes: 45/);
  for (const [job, followingStage] of [
    ["ios-simulator", "Build and stage the relay XCFramework"],
    ["android-device-acceptance", "Grant the runner user access to KVM"],
  ]) {
    const section = jobSection(workflow, job);
    assert.match(
      section,
      new RegExp(
        `pnpm install --frozen-lockfile[\\s\\S]*?pnpm --filter rn-device-acceptance build:device-backend[\\s\\S]*?pnpm --filter jazz-rn build\\n[\\s\\S]*?${followingStage}`,
      ),
      `${job} must stage the source-built React Native public entrypoint immediately after install and before native bundling`,
    );
  }
  assertRnDeviceWorkflowContract(workflow);
  const packagingReceipt = fs.readFileSync(
    path.resolve(root, "../../dev/gates/test/jazz-rn-packaging.test.mjs"),
    "utf8",
  );
  assertPackedJvmAdmissionWorkflowContract(workflow, packagingReceipt);
  assert.throws(
    () =>
      assertPackedJvmAdmissionWorkflowContract(
        workflow.replace("JAZZ_REQUIRE_RN_JVM_CONTRACT=1", "JAZZ_REQUIRE_RN_JVM_CONTRACT=0"),
        packagingReceipt,
      ),
    /must require the packed JVM admission receipt/,
    "the device lane must not silently make the JVM receipt optional",
  );
  assert.throws(
    () =>
      assertRnDeviceWorkflowContract(
        workflow.replace(
          "contains(github.event.pull_request.labels.*.name, 'rn-preview-release')",
          "contains(github.event.pull_request.labels.*.name, 'react-native')",
        ),
      ),
    /identical opt-in contract|same-repository RN-preview PR/,
    "a planted broad Android label must not silently enable a different device gate",
  );
  assert.doesNotMatch(workflow, /labels\.\*\.name, 'react-native'/);
  assert.match(workflow, /scripts\/create-android-avd\.sh[\s\\]+jazz-device-acceptance-api35/);
  assert.doesNotMatch(workflow, /yes no \| avdmanager/);
});

test("Android AVD creation supplies one default-safe answer and fails closed on a second prompt", () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "jazz-avdmanager-"));
  const transcript = path.join(directory, "transcript");
  const avdHome = path.join(directory, "lane-local-avd");
  const avdmanager = path.join(directory, "avdmanager");
  fs.writeFileSync(
    avdmanager,
    `#!/usr/bin/env bash
set -euo pipefail
[[ "$*" == "create avd --force --name acceptance --package system-images;android-35;google_apis;x86_64" ]]
IFS= read -r first
[[ "$first" == no ]]
if IFS= read -r second; then
  printf 'unexpected extra answer: %s\\n' "$second" >&2
  exit 1
fi
if [[ "\${JAZZ_AVD_REQUIRE_SECOND_PROMPT:-}" == 1 ]]; then
  echo 'second prompt was left unanswered' >&2
  exit 42
fi
if [[ "\${JAZZ_AVD_OMIT_FILES:-}" != 1 ]]; then
  output_home="\${JAZZ_AVD_WRONG_HOME:-$ANDROID_AVD_HOME}"
  mkdir -p "$output_home/acceptance.avd"
  : > "$output_home/acceptance.ini"
  : > "$output_home/acceptance.avd/config.ini"
fi
printf '%s' "$first" > "$JAZZ_AVD_TRANSCRIPT"
`,
    { mode: 0o755 },
  );
  execFileSync(
    "bash",
    [
      path.join(root, "scripts/create-android-avd.sh"),
      "acceptance",
      "system-images;android-35;google_apis;x86_64",
    ],
    {
      env: {
        ...process.env,
        ANDROID_AVD_HOME: avdHome,
        JAZZ_DEVICE_AVDMANAGER: avdmanager,
        JAZZ_AVD_TRANSCRIPT: transcript,
      },
    },
  );
  assert.equal(fs.readFileSync(transcript, "utf8"), "no");
  assert.throws(() =>
    execFileSync(
      "bash",
      [
        path.join(root, "scripts/create-android-avd.sh"),
        "acceptance",
        "system-images;android-35;google_apis;x86_64",
      ],
      {
        env: {
          ...process.env,
          ANDROID_AVD_HOME: avdHome,
          JAZZ_DEVICE_AVDMANAGER: avdmanager,
          JAZZ_AVD_TRANSCRIPT: transcript,
          JAZZ_AVD_REQUIRE_SECOND_PROMPT: "1",
        },
      },
    ),
  );

  const globalAvdHome = path.join(directory, "runner-global-avd");
  assert.throws(
    () =>
      execFileSync(
        "bash",
        [
          path.join(root, "scripts/create-android-avd.sh"),
          "acceptance",
          "system-images;android-35;google_apis;x86_64",
        ],
        {
          env: {
            ...process.env,
            ANDROID_AVD_HOME: path.join(directory, "wrong-placement"),
            JAZZ_DEVICE_AVDMANAGER: avdmanager,
            JAZZ_AVD_TRANSCRIPT: transcript,
            JAZZ_AVD_WRONG_HOME: globalAvdHome,
          },
        },
      ),
    /configured lane-local device/,
    "creation must fail rather than letting boot search a runner-global AVD home",
  );

  assert.throws(
    () =>
      execFileSync(
        "bash",
        [
          path.join(root, "scripts/create-android-avd.sh"),
          "acceptance",
          "system-images;android-35;google_apis;x86_64",
        ],
        {
          env: {
            ...process.env,
            ANDROID_AVD_HOME: path.join(directory, "missing-files"),
            JAZZ_DEVICE_AVDMANAGER: avdmanager,
            JAZZ_AVD_TRANSCRIPT: transcript,
            JAZZ_AVD_OMIT_FILES: "1",
          },
        },
      ),
    /configured lane-local device/,
    "creation must fail when avdmanager reports success without both AVD files",
  );
});

test("checksum pin rejects a planted corrupt cache archive", () => {
  const archive = path.join(
    fs.mkdtempSync(path.join(os.tmpdir(), "jazz-corrupt-cache-")),
    "jdk.tgz",
  );
  fs.writeFileSync(archive, "corrupt");
  assert.throws(() =>
    execFileSync("bash", [
      path.join(root, "scripts/verify-pinned-archive.sh"),
      archive,
      "0".repeat(64),
    ]),
  );
});

test("iOS fixture owns launch-bound metadata and trusted ABI/admission probes", () => {
  const fixture = read("native/ios/JazzDeviceFixture.mm");
  const checkedInFixture = read("ios/JazzDeviceFixture.mm");
  assert.match(fixture, /RCT_REMAP_METHOD\(edgeEndpoint/);
  assert.match(
    fixture,
    /url.user != nil \|\| url.password != nil \|\| url.query != nil \|\| url.fragment != nil/,
  );
  assert.match(fixture, /RCT_REMAP_METHOD\(receiptContext/);
  assert.doesNotMatch(
    fixture,
    /JazzRelayTrustedAdmission|JazzDeviceAdmitPrivateSession|JazzDeviceBearer|admitScopeJSON|withScopeJSON|sqlite_path|@"claims"/,
  );
  assert.ok(fixture.includes("-JazzDeviceEdgeEndpoint"));
  assert.ok(read("scripts/run-ios.mjs").includes("-JazzDeviceEdgeEndpoint"));
  for (const key of ["-JazzDeviceRunNonce", "-JazzDeviceDeviceIdentifier"]) {
    assert.match(fixture, new RegExp(key));
  }
  assert.match(fixture, /#import <CommonCrypto\/CommonDigest\.h>/);
  assert.match(fixture, /NSBundle\.mainBundle\.executablePath/);
  assert.match(fixture, /CC_SHA256\(data\.bytes, \(CC_LONG\)data\.length, digest\)/);
  assert.doesNotMatch(fixture, /JazzDeviceBuildFingerprint/);
  assert.match(fixture, /RCT_REMAP_METHOD\(recordReceipt/);
  for (const candidate of [fixture, checkedInFixture]) {
    assert.match(candidate, /RCT_REMAP_METHOD\(recordDiagnostic/);
    assert.match(candidate, /RCT_REMAP_METHOD\(clearDiagnostic/);
    assert.match(candidate, /jazz-device-diagnostic\.txt/);
    assert.match(candidate, /JazzDeviceDiagnosticCodes\(\) containsObject:detail/);
    assertOrderedDiagnosticCodes(candidate, "ios");
    assert.throws(
      () => assertOrderedDiagnosticCodes(swapSubscriptionWriteStages(candidate), "ios"),
      /must exactly follow the shared order/,
      "swapping two codes must fail even when generated and checked-in fixtures agree",
    );
  }
  assert.match(fixture, /JAZZ_DEVICE_RESULT/);
  assert.match(fixture, /NSDataWritingAtomic/);
  assert.doesNotMatch(fixture, /recordReceipt[\s\S]*JazzRelayTrustedAdmission/);
});

test("iOS acceptance embeds JavaScript and reports launch diagnostics on receipt timeout", () => {
  const workflow = fs.readFileSync(
    path.resolve(root, "../../.github/workflows/rn-device-acceptance.yml"),
    "utf8",
  );
  const driver = read("scripts/run-ios.mjs");
  assert.match(workflow, /-configuration Release -sdk iphonesimulator/);
  assert.match(workflow, /Release-iphonesimulator\/JazzRNdeviceacceptance\.app/);
  for (const detail of [
    "parseLaunchProcessId",
    "get_app_container",
    "jazz-device-receipt.ndjson",
    "jazz-device-diagnostic.txt",
    "app JavaScript/native diagnostic",
    "receiptFile",
    "rmSync\\(receiptFilePath\\(\\)",
    "launchctl",
    "recent app logs \\(capped\\)",
    'process == "JazzRNdeviceacceptance"',
  ]) {
    assert.match(driver, new RegExp(detail));
  }
  assert.match(driver, /assertDeviceReceipt\(receiptFile\(\), expected\)/);
  // The sandbox file is the receipt transport. App logs remain diagnostics
  // only: release React Native logging is not reliable evidence transport.
  assert.doesNotMatch(driver, /assertDeviceReceipt\(receiptOutput\(\), expected\)/);
  assert.doesNotMatch(driver, /eventMessage CONTAINS 'JAZZ_DEVICE_RESULT'/);
  const app = read("App.tsx");
  assert.match(app, /await proveAdmittedRelay/);
  assert.match(app, /installNativeForegroundRuntime/);
  assert.match(app, /proveForegroundByteAbi/);
  assert.match(app, /proveForegroundRevoked/);
  assert.match(app, /encodeNativeForegroundCommand/);
  assert.match(app, /decodeNativeForegroundResponse/);
  assert.match(app, /await proveLogoutRevocation/);
  assert.match(app, /await proveAuthScopeSwitch/);
  assert.match(app, /switchNativeRelayAuthScope/);
  assert.match(app, /closeNativeRelay/);
  assert.match(app, /oldScopeForeground = foregroundFactory\.openAttached\(scopeA\.capability\)/);
  assert.match(
    app,
    /markFailure\("foreground-open-failed"\);\s+const revocableForeground = foregroundFactory\.openAttached\(capability\)/,
  );
  assert.match(app, /proveForegroundRevoked\(oldScopeForeground, foregroundCodec\.encode\)/);
  assert.match(
    app,
    /proveForegroundByteAbi\(foregroundFactory, scopeB\.capability, foregroundCodec, markFailure\)/,
  );
  assert.match(app, /await recordDeviceReceipt\(results\.join\("\\n"\)\)/);
  assert.match(app, /createDeviceDiagnosticTracker/);
  assert.match(app, /observeTrustedAdmissionLifecycle\(diagnostic\.mark\)/);
  assert.match(app, /await diagnostic\.clear\(\)/);
  assert.match(app, /diagnostic\.mark\("receipt-write-failed"\)/);
  assert.match(app, /diagnostic\.retry\(\)/);
  assert.doesNotMatch(app, /reason instanceof Error|String\(reason\)|\.message/);
  assert.ok(
    app.indexOf("await observeTrustedAdmissionLifecycle(diagnostic.mark)") <
      app.indexOf("await diagnostic.clear()") &&
      app.indexOf("await diagnostic.clear()") < app.indexOf("await recordDeviceReceipt"),
    "the native receipt sink must run only after the complete JS relay lifecycle proof",
  );
});

test("Android validates the synchronous boundary sink before awaiting native Core acknowledgement", () => {
  const foreground = read("src/high-level-foreground.ts");
  assert.match(
    foreground,
    /boundary\?\.\("js-before-core-await"\);\s*await waitForCoreObservation\(\);\s*boundary\?\.\("js-core-await-returned"\)/,
  );
  const android = read("native/android/JazzDeviceFixtureModule.kt");
  assert.match(
    android,
    /@ReactMethod\(isBlockingSynchronousMethod = true\)\s*fun recordSeedBoundary/,
  );
  assert.match(android, /setOf\("js-before-core-await"/);
});

test("both platforms use the shared Rust-generated schema through account admission", () => {
  const fixture = JSON.parse(read("native/device-fixture.json"));
  const source = api.createSourceFile("scope-fixture.ts", read("src/scope-fixture.ts")).sourceFile;
  const declaration = source.statements
    .filter(ts.isVariableStatement)
    .flatMap((statement) => [...statement.declarationList.declarations])
    .find((declaration) => declaration.name.getText(source) === "schemaSource");
  assert.ok(declaration?.initializer && ts.isStringLiteral(declaration.initializer));
  assert.deepEqual(JSON.parse(declaration.initializer.text), fixture.schema);
  const adapter = read("src/native-fixture.ts");
  assert.match(adapter, /createNativeAccountTestSession/);
  assert.match(adapter, /schemaSource/);
  assert.match(adapter, /manager.getLoggedIn\(\)/);
  assert.match(adapter, /accounts.phase === "verify"/);
  for (const file of [
    "native/ios/JazzDeviceFixture.mm",
    "ios/JazzDeviceFixture.mm",
    "android/app/build.gradle",
    "plugins/with-jazz-device-fixture.cjs",
  ])
    assert.doesNotMatch(read(file), /JAZZ_DEVICE_SCHEMA_JSON|NSString \*schema/);
});

test("Android metadata diagnostics survive host filtering and generated source copies", () => {
  const fixture = read("native/android/JazzDeviceFixtureModule.kt");
  assert.equal(
    fixture,
    read("android/app/src/main/java/dev/jazz/rndeviceacceptance/JazzDeviceFixtureModule.kt"),
  );
  assert.match(read("scripts/run-android.mjs"), /"JazzFixtureMetadata:E"/);
  const metadata = fixture.slice(
    fixture.indexOf("@ReactMethod fun receiptContext"),
    fixture.indexOf("private fun sha256File"),
  );
  assert.doesNotMatch(metadata, /Log\.e\([^\n]*(?:error|nonce|intent|buildFingerprint)/);
  assert.doesNotMatch(metadata, /promise\.reject\([^\n]*error/);
  assert.match(metadata, /receipt-failed-\$stage/);
});
