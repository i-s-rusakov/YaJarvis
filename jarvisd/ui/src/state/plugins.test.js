// node --test jarvisd/ui/src/state/plugins.test.js
import { test } from "node:test";
import assert from "node:assert/strict";
import { PL, plCatItem, plHasUpdate, plItems, plMergeItems, plState } from "./plugins.js";

const fileDlna = {
  id: "cast-dlna", name: "DLNA", version: "0.4.0", source: "file",
  description: "Трансляция на колонку", enabled: true, running: true, official: false,
};
const dlnaCatalog = {
  id: "cast-dlna", name: "DLNA (каталог)", version: "0.9.0", repo: "i-s-rusakov/yajarvis-plugin-dlna",
  description: "Каталожное описание",
};

test("плагин из файла и запись каталога с тем же id — одна строка без ложного обновления", () => {
  const out = plMergeItems([fileDlna], [], [dlnaCatalog]);
  assert.equal(out.length, 1);
  const row = out[0];
  assert.equal(row.id, "cast-dlna");
  assert.equal(row.name, "DLNA");
  assert.equal(row.description, "Трансляция на колонку");
  assert.equal(row.inst, fileDlna);
  assert.equal(row.matchedById, true);
  assert.equal(row.version, "0.4.0");
  assert.equal(plHasUpdate(fileDlna, row), false);
  assert.deepEqual(plState(row), { cls: "ok", text: "работает" });

  PL.data = { installed: [fileDlna] };
  PL.community.items = [dlnaCatalog];
  assert.equal(plCatItem(fileDlna), undefined);
  assert.equal(plHasUpdate(fileDlna), false);
  assert.equal(plItems().length, 1);
});

test("плагин, установленный из репозитория, сопоставляется по репозиторию", () => {
  const repoPlugin = { ...fileDlna, source: "https://github.com/i-s-rusakov/yajarvis-plugin-dlna", version: "0.4.0" };
  const out = plMergeItems([repoPlugin], [], [dlnaCatalog]);
  assert.equal(out.length, 1);
  assert.equal(out[0].inst, repoPlugin);
  assert.equal(out[0].matchedById, undefined);
  assert.equal(out[0].version, "0.9.0");
  assert.equal(plHasUpdate(repoPlugin, out[0]), true);
  assert.equal(out[0].description, "Трансляция на колонку");
});

test("официальный плагин не затрагивается и не сопоставляется с community по id", () => {
  const youtube = { id: "youtube", name: "YouTube", version: "1.0.0", source: "newfpv/yajarvis-plugin-youtube", enabled: true, running: true, official: true };
  const officialItem = { id: "youtube", name: "YouTube", version: "1.2.0", description: "Видео", official: true };
  const communityYoutube = { id: "youtube", name: "YouTube fork", version: "9.0.0", repo: "fork/yajarvis-plugin-youtube" };
  const out = plMergeItems([youtube], [officialItem], [communityYoutube]);
  assert.equal(out.length, 2);
  const officialRow = out.find((x) => x.official);
  assert.equal(officialRow.inst, youtube);
  assert.equal(officialRow.version, "1.2.0");
  assert.equal(plHasUpdate(youtube, officialRow), true);
  const communityRow = out.find((x) => !x.official);
  assert.equal(communityRow.inst, undefined);
  assert.equal(communityRow.matchedById, undefined);
});

test("при двух записях каталога с одним id выбирается первая", () => {
  const first = { ...dlnaCatalog, repo: "first/yajarvis-plugin-dlna" };
  const second = { ...dlnaCatalog, repo: "second/yajarvis-plugin-dlna" };
  const out = plMergeItems([fileDlna], [], [first, second]);
  assert.equal(out.length, 2);
  assert.equal(out[0].inst, fileDlna);
  assert.equal(out[0].matchedById, true);
  assert.equal(out[0].repo, "first/yajarvis-plugin-dlna");
  assert.equal(out[1].inst, undefined);
  assert.equal(out[1].matchedById, undefined);
});

test("запись каталога без установленного плагина остаётся доступной для установки", () => {
  const other = { id: "cast-airplay", name: "AirPlay", version: "0.2.0", repo: "i-s-rusakov/yajarvis-plugin-airplay" };
  const out = plMergeItems([], [], [other]);
  assert.equal(out.length, 1);
  assert.equal(out[0].inst, undefined);
  assert.deepEqual(plState(out[0]), { cls: "", text: "не установлен" });
});
