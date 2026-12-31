import { Card } from "@astryxdesign/core/Card";
import { Grid } from "@astryxdesign/core/Grid";
import { Link } from "@astryxdesign/core/Link";
import { VStack } from "@astryxdesign/core/Stack";
import { Heading, Text } from "@astryxdesign/core/Text";
import { memoryTests, type MemoryTest } from "@/lib/showcase/field-metrics";

const repo = "https://github.com/garden-co/jazz";

function Harness({ path }: { path: string | null }) {
  if (!path) return null;
  return (
    <Link href={`${repo}/tree/main/${path}`} isExternalLink hasUnderline>
      How it is measured
    </Link>
  );
}

function MemoryCard({ result }: { result: MemoryTest }) {
  return (
    <Card className="h-full">
      <VStack gap={1}>
        <Text type="supporting" display="block">
          {result.scenario}
        </Text>
        <Text size="2xl" weight="medium" hasTabularNumbers display="block">
          At least {result.held.toLocaleString("en-US")} {result.unit}
        </Text>
        <Text as="p" hasTabularNumbers display="block">
          The server used at most {result.serverPeakMiB} MiB.
        </Text>
      </VStack>
    </Card>
  );
}

function MemoryTests({ results }: { results: MemoryTest[] }) {
  return (
    <VStack gap={2}>
      <Heading level={4}>Memory use</Heading>
      <Text as="p" color="secondary" display="block" className="max-w-3xl">
        How much data the app held in our memory test. The test ended before either case reached its
        memory limits: {memoryTests.limits}. It measures memory, not speed.
      </Text>
      <VStack gap={3}>
        {results.map((result) => (
          <MemoryCard key={result.scenario} result={result} />
        ))}
      </VStack>
      <Text type="supporting" display="block">
        Measured {memoryTests.measured} on {memoryTests.build}. {memoryTests.method}
      </Text>
      <Harness path={memoryTests.harness} />
    </VStack>
  );
}

/** Memory use of one example, when it has been measured. */
export function FieldMetrics({ exampleId }: { exampleId: string }) {
  const results = memoryTests.byExample[exampleId] ?? [];
  if (!results.length) return null;
  return (
    <Grid columns={{ minWidth: 320, max: 2 }} gap={6}>
      <MemoryTests results={results} />
    </Grid>
  );
}
