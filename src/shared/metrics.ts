/**
 * Minimal CloudWatch Embedded Metric Format (EMF) emitter.
 * A log line with an `_aws` block is turned into a custom metric by CloudWatch
 * asynchronously: no PutMetricData call, no extra latency, no extra IAM.
 * https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch_Embedded_Metric_Format_Specification.html
 */
export type MetricUnit = "Count" | "Milliseconds" | "None";

export interface Metrics {
  /** Emit one metric data point. Dimensions are kept low-cardinality on purpose. */
  put(name: string, value: number, unit?: MetricUnit, dimensions?: Record<string, string>): void;
}

export const METRICS_NAMESPACE = "WebhookIngest";

export function buildEmf(
  namespace: string,
  name: string,
  value: number,
  unit: MetricUnit,
  dimensions: Record<string, string>,
  timestamp: number,
): Record<string, unknown> {
  return {
    _aws: {
      Timestamp: timestamp,
      CloudWatchMetrics: [
        {
          Namespace: namespace,
          Dimensions: [Object.keys(dimensions)],
          Metrics: [{ Name: name, Unit: unit }],
        },
      ],
    },
    ...dimensions,
    [name]: value,
  };
}

export function createMetrics(
  service: string,
  opts: { sink?: (line: string) => void; now?: () => number; namespace?: string } = {},
): Metrics {
  const sink = opts.sink ?? ((line) => process.stdout.write(line + "\n"));
  const now = opts.now ?? Date.now;
  const namespace = opts.namespace ?? METRICS_NAMESPACE;
  return {
    put(name, value, unit = "Count", dimensions = {}) {
      sink(JSON.stringify(buildEmf(namespace, name, value, unit, { Service: service, ...dimensions }, now())));
    },
  };
}

/** No-op metrics for tests and the local demo. */
export const nullMetrics: Metrics = { put: () => undefined };
