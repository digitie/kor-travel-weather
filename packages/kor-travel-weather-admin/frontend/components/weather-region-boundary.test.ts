import { readFileSync } from "node:fs";
import { readRequestId, withRequestId } from "@kor-travel/ui/request-id";
import ts from "typescript";
import { describe, expect, it, vi } from "vitest";

import { readBody } from "@/lib/http";

const source = readFileSync(new URL("./weather-region-boundary.tsx", import.meta.url), "utf8");
const tree = ts.createSourceFile("boundary.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
let callback: ts.Expression | undefined;
function visit(node: ts.Node) {
  if (ts.isCallExpression(node) && node.expression.getText(tree) === "useEffect") callback = node.arguments[0];
  ts.forEachChild(node, visit);
}
visit(tree);
if (!callback) throw new Error("실제 지도 effect가 필요합니다.");
const effect = ts.transpileModule(`const effect = ${callback.getText(tree)}; return effect;`, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
const paddingNode = tree.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === "sheetPadding");
if (!paddingNode) throw new Error("시트 여백 함수가 필요합니다.");
const sheetPadding = new Function(`${ts.transpileModule(paddingNode.getText(tree), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText}; return sheetPadding;`)() as
  (stage: unknown, bounds: object, covered: { bottom: number; left: number }) => { top: number; right: number; bottom: number; left: number };
function fixture(width: number, fetcher: ReturnType<typeof vi.fn>, height = 800, covered = 0) {
  const listeners = new Map<string, (event: object) => void>();
  const setBoundary = vi.fn();
  const stage = { querySelector: () => ({ getBoundingClientRect: () => ({ left: width - 350 }) }) };
  const map = {
    on: vi.fn((event: string, fn: (event: object) => void) => listeners.set(event, fn)),
    off: vi.fn((event: string) => listeners.delete(event)),
    getContainer: () => ({ getBoundingClientRect: () => ({ width, height, right: width }), closest: () => stage }), fitBounds: vi.fn(),
  };
  const message = vi.fn();
  const run = new Function("map", "request", "setBoundary", "setMessage", "fetch", "readBody", "readRequestId", "withRequestId", "sheetCover", "sheetPadding", effect)(map, { latitude: 37, longitude: 127, level: "emd" }, setBoundary, message, fetcher, readBody, readRequestId, withRequestId, () => ({ bottom: covered, left: 0 }), () => ({ top: 14, right: 28, bottom: covered + 14, left: 28 }));
  return { map, setBoundary, listeners, message, cleanup: run() as () => void };
}
const boundary = { name: "테스트동", bbox: [127, 37, 127.1, 37.1], feature: { type: "Feature", properties: {}, geometry: { type: "Polygon", coordinates: [] } } };
const flush = async () => { await new Promise(resolve => setImmediate(resolve)); };
describe("지역 경계 지도 생명주기", () => {
  it.each([[1440, 0], [390, 208]])("폭%s에서 시트가 %spx를 덮어도 경계를 보이는 자리에 맞춘다", async (width, covered) => {
    const current = fixture(width, vi.fn().mockResolvedValue(new Response(JSON.stringify({ data: boundary }))), 634, covered);
    await flush();
    expect(current.setBoundary).toHaveBeenCalledWith(boundary);
    expect(current.map.fitBounds).toHaveBeenCalledOnce();
    const { padding } = current.map.fitBounds.mock.calls[0][1];
    if (covered) expect(padding.bottom).toBeGreaterThan(covered);
    else expect(padding.right).toBeGreaterThan(350);
    current.cleanup(); expect(current.listeners.size).toBe(0);
  });
  it("시트가 있으면 지도 단추 아래와 확대 단추 왼쪽에 맞추고, 자리가 좁으면 시트만 피한다", () => {
    const stage = { querySelector: (selector: string) => ({ getBoundingClientRect: () => selector.includes("picker")
      ? { height: 46, bottom: 257 } : { width: 54, left: 294 } }) };
    const bounds = { top: 198, right: 348, width: 336, height: 433 };
    expect(sheetPadding(stage, bounds, { bottom: 224, left: 0 })).toEqual({ top: 69, right: 64, bottom: 238, left: 28 });
    // 휴대폰 가로에서는 왼쪽 시트를 피한다.
    expect(sheetPadding(stage, { ...bounds, width: 820, right: 832 }, { bottom: 0, left: 340 })).toMatchObject({ left: 368, bottom: 14 });
    const plain = { top: 14, right: 28, bottom: 334, left: 28 };
    expect(sheetPadding(stage, bounds, { bottom: 320, left: 0 })).toEqual(plain);
    // 배경지도 키가 없으면 지도 단추가 없다.
    expect(sheetPadding({ querySelector: () => null }, bounds, { bottom: 320, left: 0 })).toEqual(plain);
  });
  it("늦은 응답은 새 선택을 이동시키지 않고 사용자의 수동 이동도 덮지 않는다", async () => {
    let resolve!: (response: Response) => void;
    const fetcher = vi.fn<(url: string, init: RequestInit) => Promise<Response>>(() => new Promise<Response>(done => { resolve = done; }));
    const old = fixture(1440, fetcher);
    old.cleanup(); resolve(new Response(JSON.stringify({ data: boundary }))); await flush();
    expect(fetcher.mock.calls[0][1].signal?.aborted).toBe(true);
    expect(old.setBoundary).not.toHaveBeenCalled(); expect(old.map.fitBounds).not.toHaveBeenCalled();
    const current = fixture(375, vi.fn().mockResolvedValue(new Response(JSON.stringify({ data: boundary }))));
    current.listeners.get("movestart")?.({ originalEvent: {} }); await flush();
    expect(current.setBoundary).toHaveBeenCalled(); expect(current.map.fitBounds).not.toHaveBeenCalled(); current.cleanup();
  });
  it.each([
    ["본문의 번호", JSON.stringify({ data: null, detail: "연결 실패", request_id: "req-body" }), {}, "연결 실패 (요청 번호 req-body)"],
    ["본문이 JSON이 아니면 헤더의 번호", "<html>", { "x-request-id": "req-header" }, "행정 경계를 읽지 못했습니다. (요청 번호 req-header)"],
    ["번호가 없으면 문구만", JSON.stringify({ data: null, detail: "연결 실패" }), {}, "연결 실패"],
  ])("실패 문구에 요청 번호를 붙인다: %s", async (_name, body, headers, expected) => {
    const current = fixture(1440, vi.fn().mockResolvedValue(new Response(body, { status: 502, headers })));
    await flush(); expect(current.message).toHaveBeenLastCalledWith(expected);
    expect(current.setBoundary).not.toHaveBeenCalled(); current.cleanup();
  });
  it("경계가 없거나 시트 위에 지도가 거의 남지 않으면 지도를 옮기지 않는다", async () => {
    const absent = fixture(320, vi.fn().mockResolvedValue(new Response(JSON.stringify({ data: null }))));
    await flush(); expect(absent.map.fitBounds).not.toHaveBeenCalled(); absent.cleanup();
    const enlarged = fixture(320, vi.fn().mockResolvedValue(new Response(JSON.stringify({ data: boundary }))), 448, 397);
    await flush(); expect(enlarged.setBoundary).toHaveBeenCalled(); expect(enlarged.map.fitBounds).not.toHaveBeenCalled(); enlarged.cleanup();
  });
});
