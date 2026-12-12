// 주소 갱신은 Weather 코드 위치에 고정된 세 가지 Dagster 동작만 사용한다.
export const DAGSTER_LOCATION_NAME = "kortravelweather_dagster.definitions";
/** Name Dagster gives the single implicit repository of a `Definitions` module. */
export const DAGSTER_REPOSITORY_NAME = "__repository__";
export function dagsterUiBase(): string {
  return (process.env.NEXT_PUBLIC_DAGSTER_URL ?? "https://weather-dagster.digitie.mywire.org").replace(/\/+$/, "");
}

export function dagsterRunUrl(runId: string): string {
  return `${dagsterUiBase()}/runs/${encodeURIComponent(runId)}`;
}


// 관리자 수동 주소 갱신 BFF 전용. 일반 readonly operation allowlist에는 등록하지 않는다.
export const ADDRESS_REFRESH_PREVIOUS_QUERY = 'query PreviousAddressRefresh($location: String!, $requestId: String!) { runsOrError(limit: 1, filter: { pipelineName: "address_refresh_job", tags: [{key: "dagster/code_location", value: $location}, {key: "kortravel/address-request", value: $requestId}] }) { __typename ... on Runs { results { runId status } } } }';
export const ADDRESS_REFRESH_ACTIVE_QUERY = 'query ActiveAddressRefresh($location: String!) { runsOrError(limit: 1, filter: { pipelineName: "address_refresh_job", statuses: [QUEUED, NOT_STARTED, STARTING, STARTED, CANCELING], tags: [{key: "dagster/code_location", value: $location}] }) { __typename ... on Runs { results { runId status } } } }';
export const ADDRESS_REFRESH_LAUNCH_MUTATION = 'mutation LaunchAddressRefresh($requestId: String!, $executionParams: ExecutionParams!) { launchRun: launchIdempotentRun(requestId: $requestId, executionParams: $executionParams) { __typename ... on IdempotentLaunchRunSuccess { replayed run { runId status } } } }';
