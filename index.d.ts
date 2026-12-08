import type { HubSpec } from "@pal-lang/sdk/hub";

/** This package's version, as sent in the `Pal-Client` header. */
export declare const VERSION: string;
/** The largest answer body the plugin reads (5 MB). */
export declare const MAX_BODY_BYTES: number;
/**
 * The http hub plugin. Given a `HubCall` (the optional last argument of each link method), every request carries
 * `Pal-Request-Id` (new per exchange; a retry is a new exchange) and `Pal-Correlation-Id`, and each exchange is reported
 * to `call.report` once it ends (`HubExchange`); without one, neither header is sent and nothing is reported.
 */
declare const spec: HubSpec;
export default spec;
