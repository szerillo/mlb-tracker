/**
 * Hitter grades pull — self-contained & namespaced (everything starts with "hgr"/"HGR").
 * ---------------------------------------------------------------------------------------
 * Nothing here collides with your wFIP / Bartolo code. The installer only ever
 * creates/deletes a trigger whose handler is "hgrOnCheckboxEdit".
 *
 * WHAT IT DOES  (checkbox TRUE = pull, FALSE = restore originals)
 *   • Hitter Profiles : col A names -> B = Damage, C = SEAGER/Eye
 *   • Batter Projected: col A names -> B = blended wOBA
 *                       col I names -> J = FLD/game, K = BSR/game
 *   • Batter xwOBA    : col A names -> B = blended wOBA, and C is CLEARED
 *                       (so your D formula collapses to B)
 *
 * Matches by player NAME (accent- and suffix-insensitive: "Bobby Witt Jr." == "Bobby Witt").
 * Names not found in the feeds are left exactly as they are.
 *
 * DATA (recomputed daily by the site):
 *   grades_v2.json     -> Damage(power), Eye(eye), FLD_150(fld), BSR_150(bsr)
 *   staff_offense.json -> blended wOBA (proj)   [STAFF_OFF_v2]
 *
 * FLD/BSR SCALE: written as runs per GAME = grades_v2 (runs per 150 G) / 150.
 *   -> change HGR_FLDBSR_DIV below to 1 if you'd rather store the per-150 number.
 *
 * SETUP
 *   1. Extensions -> Apps Script -> "+" -> new script file "HitterGrades" -> paste this -> Save.
 *   2. Insert a checkbox on the Dashboard at HGR_CHECKBOX_A1 (L2). Confirm the cell is empty first.
 *   3. Function dropdown -> hgrInstallTrigger -> Run -> approve the prompt (one time).
 *   4. Tick the box to pull; untick to restore.
 *   (You can also just Run hgrPull / hgrRestore straight from the editor.)
 */

var HGR_GRADES_URL  = "https://mlb-tracker-256.pages.dev/data/grades_v2.json";
var HGR_WOBA_URL    = "https://mlb-tracker-256.pages.dev/data/staff_offense.json";

var HGR_TAB_PROFILES = "Hitter Profiles";   // A=name, B=Damage, C=Eye
var HGR_TAB_BATPROJ  = "Batter Projected";  // A=name->B=wOBA ; I=name->J=FLD,K=BSR
var HGR_TAB_XWOBA    = "Batter xwOBA";       // A=name->B=wOBA, clear C
var HGR_CHECKBOX_TAB = "Dashboard";
var HGR_CHECKBOX_A1  = "L2";                  // <-- put the pull checkbox here (free cell)

var HGR_FLDBSR_DIV   = 150;                    // FLD/BSR written as runs/150 ÷ this (150 => per game)
var HGR_WOBA_DP      = 4;                      // rounding for wOBA
var HGR_FLDBSR_DP    = 4;                      // rounding for FLD/BSR per-game
var HGR_BACKUP_SHEET = "_hgr_backup";

/* ------------------------------------------------------------------ triggers */

function hgrInstallTrigger() {
  var ss = SpreadsheetApp.getActive();
  ScriptApp.getProjectTriggers().forEach(function (t) {
    if (t.getHandlerFunction() === "hgrOnCheckboxEdit") ScriptApp.deleteTrigger(t);
  });
  ScriptApp.newTrigger("hgrOnCheckboxEdit").forSpreadsheet(ss).onEdit().create();
  try { SpreadsheetApp.getActive().toast("Trigger installed — tick " +
    HGR_CHECKBOX_TAB + "!" + HGR_CHECKBOX_A1 + " to pull.", "Hitters", 6); } catch (e) {}
}

function hgrOnCheckboxEdit(e) {
  try {
    if (!e || !e.range) return;
    if (e.range.getSheet().getName() !== HGR_CHECKBOX_TAB) return;
    if (e.range.getA1Notation() !== HGR_CHECKBOX_A1) return;
    if (e.value === "TRUE" || e.value === true) hgrPull();
    else hgrRestore();
  } catch (err) {
    SpreadsheetApp.getActive().toast("Hitter pull error: " + err, "Hitters", 8);
  }
}

/* ------------------------------------------------------------------ helpers */

var HGR_SUFFIX = { jr: 1, sr: 1, ii: 1, iii: 1, iv: 1, v: 1 };

function hgrNorm_(s) {
  var n = String(s == null ? "" : s)
    .normalize("NFKD").replace(/[^\x00-\x7F]/g, "")   // strip accents
    .toLowerCase().replace(/[^a-z ]/g, "").replace(/\s+/g, " ").trim();
  var parts = n.split(" ");
  while (parts.length > 1 && HGR_SUFFIX[parts[parts.length - 1]]) parts.pop();  // drop jr/sr/iii...
  return parts.join(" ");
}

function hgrFetchJson_(url) {
  var resp = UrlFetchApp.fetch(url, { muteHttpExceptions: true });
  if (resp.getResponseCode() !== 200) throw new Error("feed HTTP " + resp.getResponseCode() + " " + url);
  return JSON.parse(resp.getContentText());
}

/** Returns { dmg:{}, eye:{}, fld:{}, bsr:{}, woba:{} } all keyed by normalized name. */
function hgrBuildMaps_() {
  var g = hgrFetchJson_(HGR_GRADES_URL);
  var so = hgrFetchJson_(HGR_WOBA_URL);
  var dmg = {}, eye = {}, fld = {}, bsr = {}, woba = {};
  var by = g.by_name || g;
  Object.keys(by).forEach(function (k) {
    var p = by[k]; if (!p) return;
    var key = hgrNorm_(k);   // grades_v2 key is already lowercased "first last"; name field is "Last, First"
    if (!key) return;
    if (p.power != null) dmg[key] = p.power;
    if (p.eye   != null) eye[key] = p.eye;
    if (p.fld   != null) fld[key] = p.fld;
    if (p.bsr   != null) bsr[key] = p.bsr;
  });
  var pls = so.players || so;
  Object.keys(pls).forEach(function (id) {
    var p = pls[id]; if (!p || !p.name || p.proj == null) return;
    woba[hgrNorm_(p.name)] = p.proj;
  });
  return { dmg: dmg, eye: eye, fld: fld, bsr: bsr, woba: woba };
}

function hgrSheet_(name) {
  var sh = SpreadsheetApp.getActive().getSheetByName(name);
  if (!sh) throw new Error('Tab not found: "' + name + '"');
  return sh;
}

function hgrBackup_(create) {
  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(HGR_BACKUP_SHEET);
  if (!sh && create) {
    sh = ss.insertSheet(HGR_BACKUP_SHEET); sh.hideSheet();
    sh.getRange("A:C").setNumberFormat("@");   // keep formulas as literal text
    sh.appendRow(["tab!a1", "formula", "value"]);
  }
  return sh || null;
}

function hgrColLetter_(col) {
  var s = ""; while (col > 0) { var r = (col - 1) % 26; s = String.fromCharCode(65 + r) + s; col = Math.floor((col - 1) / 26); } return s;
}

/**
 * Overwrite one column for the rows whose name (from nameColVals) is in `map`.
 * Untouched rows keep their exact original formula/value. Returns #written.
 * transform(mapValue) -> the value to write.
 */
function hgrWriteCol_(sh, tab, nameColVals, startRow, targetCol, map, transform, backupRows, clearVal) {
  var n = nameColVals.length;
  if (!n) return 0;
  var rng = sh.getRange(startRow, targetCol, n, 1);
  var curV = rng.getValues(), curF = rng.getFormulas();
  var out = [], wrote = 0;
  for (var i = 0; i < n; i++) {
    var nm = nameColVals[i][0];
    var key = nm ? hgrNorm_(nm) : "";
    if (key && (key in map)) {
      backupRows.push([tab + "!" + hgrColLetter_(targetCol) + (startRow + i),
                       curF[i][0], curF[i][0] ? "" : curV[i][0]]);
      out.push([ clearVal !== undefined ? clearVal : transform(map[key]) ]);
      wrote++;
    } else {
      out.push([ curF[i][0] !== "" ? curF[i][0] : curV[i][0] ]);   // preserve exactly
    }
  }
  rng.setValues(out);
  return wrote;
}

/**
 * Like hgrWriteCol_ but keyed off a SEPARATE name column and only clears (no map lookup value):
 * clears `targetCol` for every row where the name is in `map`.
 */
function hgrClearColWhere_(sh, tab, nameColVals, startRow, targetCol, map, backupRows) {
  var n = nameColVals.length; if (!n) return 0;
  var rng = sh.getRange(startRow, targetCol, n, 1);
  var curV = rng.getValues(), curF = rng.getFormulas();
  var out = [], wrote = 0;
  for (var i = 0; i < n; i++) {
    var nm = nameColVals[i][0]; var key = nm ? hgrNorm_(nm) : "";
    if (key && (key in map)) {
      backupRows.push([tab + "!" + hgrColLetter_(targetCol) + (startRow + i),
                       curF[i][0], curF[i][0] ? "" : curV[i][0]]);
      out.push([""]); wrote++;
    } else {
      out.push([ curF[i][0] !== "" ? curF[i][0] : curV[i][0] ]);
    }
  }
  rng.setValues(out);
  return wrote;
}

function hgrNameCol_(sh, col) {
  var last = sh.getLastRow();
  if (last < 2) return { vals: [], start: 2 };
  return { vals: sh.getRange(2, col, last - 1, 1).getValues(), start: 2 };
}

/* ------------------------------------------------------------------ pull / restore */

function hgrPull() {
  var ss = SpreadsheetApp.getActive();
  var m = hgrBuildMaps_();
  var backup = [];
  var rW = function (x) { return Math.round(x * Math.pow(10, HGR_WOBA_DP)) / Math.pow(10, HGR_WOBA_DP); };
  var rF = function (x) { return Math.round((x / HGR_FLDBSR_DIV) * Math.pow(10, HGR_FLDBSR_DP)) / Math.pow(10, HGR_FLDBSR_DP); };
  var w = 0;

  // Hitter Profiles: A -> B(Damage), C(Eye)
  var hp = hgrSheet_(HGR_TAB_PROFILES);
  var hpNames = hgrNameCol_(hp, 1);
  w += hgrWriteCol_(hp, HGR_TAB_PROFILES, hpNames.vals, hpNames.start, 2, m.dmg, function (v) { return v; }, backup);
  w += hgrWriteCol_(hp, HGR_TAB_PROFILES, hpNames.vals, hpNames.start, 3, m.eye, function (v) { return v; }, backup);

  // Batter Projected: A -> B(wOBA) ; I -> J(FLD), K(BSR)
  var bp = hgrSheet_(HGR_TAB_BATPROJ);
  var bpA = hgrNameCol_(bp, 1);
  w += hgrWriteCol_(bp, HGR_TAB_BATPROJ, bpA.vals, bpA.start, 2, m.woba, rW, backup);
  var bpI = hgrNameCol_(bp, 9);   // col I
  w += hgrWriteCol_(bp, HGR_TAB_BATPROJ, bpI.vals, bpI.start, 10, m.fld, rF, backup);  // J
  w += hgrWriteCol_(bp, HGR_TAB_BATPROJ, bpI.vals, bpI.start, 11, m.bsr, rF, backup);  // K

  // Batter xwOBA: A -> B(wOBA), clear C
  var bx = hgrSheet_(HGR_TAB_XWOBA);
  var bxA = hgrNameCol_(bx, 1);
  w += hgrWriteCol_(bx, HGR_TAB_XWOBA, bxA.vals, bxA.start, 2, m.woba, rW, backup);
  hgrClearColWhere_(bx, HGR_TAB_XWOBA, bxA.vals, bxA.start, 3, m.woba, backup);

  // persist backup (append; don't duplicate a cell already backed up this session)
  var bk = hgrBackup_(true);
  var have = {}; var data = bk.getDataRange().getValues();
  for (var i = 1; i < data.length; i++) if (data[i][0]) have[data[i][0]] = true;
  var fresh = backup.filter(function (b) { return !(b[0] in have); });
  if (fresh.length) bk.getRange(bk.getLastRow() + 1, 1, fresh.length, 3).setValues(fresh);

  ss.toast("Pulled hitter values into " + w + " cells (Damage/Eye/wOBA/FLD/BSR).", "Hitters", 6);
}

function hgrRestore() {
  var ss = SpreadsheetApp.getActive();
  var bk = hgrBackup_(false);
  if (!bk) { ss.toast("Nothing to restore.", "Hitters", 4); return; }
  var data = bk.getDataRange().getValues(), n = 0;
  for (var i = 1; i < data.length; i++) {
    var a1 = data[i][0]; if (!a1) continue;
    var parts = a1.split("!"); var sh = ss.getSheetByName(parts[0]); if (!sh) continue;
    var cell = sh.getRange(parts[1]);
    if (data[i][1]) cell.setFormula(data[i][1]); else cell.setValue(data[i][2]);
    n++;
  }
  ss.deleteSheet(bk);
  ss.toast("Restored " + n + " original cells.", "Hitters", 6);
}
