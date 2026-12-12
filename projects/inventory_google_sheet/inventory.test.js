const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

function loadInventory(services = {}) {
    const sandbox = vm.createContext(services);
    for (const file of ["manage_inventory.js", "inventory_dashboard.js"]) {
        vm.runInContext(fs.readFileSync(path.join(__dirname, file), "utf8"), sandbox);
    }
    return sandbox;
}

test("validation rejects invalid quantities and reports the original form row", () => {
    const { parseSubmittedRows_ } = loadInventory();
    for (const quantity of [true, new Date(0), Infinity, -1, "", "0x10"]) {
        assert.throws(
            () => parseSubmittedRows_([["", "", "", ""], ["limpeza", "Sabão", "A1", quantity]]),
            /Linha 7/
        );
    }
    assert.throws(
        () => parseSubmittedRows_([["limpeza", "Sabão", "A1", 1, " "]], true),
        /Unidade Destino/
    );
});

test("withdrawal uses all duplicate balances and keeps distinct hyphenated keys", () => {
    const { parseSubmittedRows_, planInventoryMovement_ } = loadInventory();
    const stock = [
        ["A-B", "C", "X", 10],
        ["A", "B-C", "X", 0.1],
        [" a ", "b-c", "X", 0.2],
    ];
    const submitted = parseSubmittedRows_([
        [" A ", "B-c", " X ", 0.1, "Destino 1"],
        ["a", "b-c", "X", 0.2, "Destino 2"],
    ], true);
    const plan = planInventoryMovement_(stock, submitted, -1, 0, "Operador");
    assert.equal(plan.balances.length, 1);
    assert.equal(plan.balances[0].rowIndex, 2);
    assert.equal(plan.balances[0].values[0], 0);
    assert.equal(plan.duplicates.length, 1);
    assert.equal(plan.duplicates[0], 3);
});

test("insufficient combined balance and invalid legacy balances reject the movement", () => {
    const { parseSubmittedRows_, planInventoryMovement_ } = loadInventory();
    const item = ["limpeza", "Sabão", "A1"];
    const submitted = parseSubmittedRows_([
        [...item, 3, "Destino 1"],
        [...item, 3, "Destino 2"],
    ], true);
    assert.throws(
        () => planInventoryMovement_([[...item, 5]], submitted, -1), /Saldo insuficiente/
    );
    assert.throws(() => planInventoryMovement_([[...item, "erro"]], submitted, -1), /linha 2/);
});

test("the entrypoint writes new stock, history and input clearing in one batch", () => {
    const calls = [];
    const sheets = new Map([
        ["entradas", [1, 8, [["limpeza", "Sabão", "A1", 5], [], ["limpeza", "Sabão", "A1", 2]]]],
        ["estoque", [2, 1, []]],
        ["transacoes", [3, 1, []]],
    ]);
    const spreadsheet = {
        getSheetByName: name => {
            const [id, lastRow, data] = sheets.get(name);
            return {
                getLastRow: () => lastRow,
                getMaxRows: () => lastRow,
                getSheetId: () => id,
                getRange: () => ({ getValues: () => data }),
            };
        },
        getSpreadsheetTimeZone: () => "America/Rio_Branco",
        getId: () => "inventory",
    };
    const { addItemInventory } = loadInventory({
        SpreadsheetApp: {
            getActiveSpreadsheet: () => spreadsheet,
            getUi: () => ({ alert: message => calls.push(message) }),
        },
        LockService: {
            getDocumentLock: () => ({
                tryLock: () => true,
                releaseLock: () => calls.push("released"),
            }),
        },
        Session: { getActiveUser: () => ({ getEmail: () => "" }) },
        Utilities: {
            formatDate: (_date, zone) => {
                assert.equal(zone, "America/Rio_Branco");
                return "1970-01-01T12:00:00.000Z";
            },
        },
        Sheets: { Spreadsheets: { batchUpdate: (batch, id) => calls.push({ batch, id }) } },
    });

    addItemInventory();
    assert.equal(calls.length, 3);
    assert.equal(calls[0].id, "inventory");
    assert.equal(calls[1], "released");
    assert.match(calls[2], /Linhas processadas: 2/);
    const requests = calls[0].batch.requests;
    const stock = requests.find(request => request.updateCells?.start.sheetId === 2).updateCells;
    const log = requests.find(request => request.updateCells?.start.sheetId === 3).updateCells;
    assert.equal(stock.rows[0].values[3].userEnteredValue.numberValue, 7);
    assert.equal(log.rows[0].values[0].userEnteredValue.numberValue, 25569.5);
    assert.equal(log.rows.length, 2);
    const cleared = requests.filter(request => request.repeatCell?.range.sheetId === 1);
    assert.equal(cleared.length, 2);
    assert.equal(cleared.map(request => request.repeatCell.range.startRowIndex).join(","), "5,7");
    assert.ok(cleared.every(request => request.repeatCell.range.endColumnIndex === 4));
});

test("demo balances match the history and the dashboard supports pt_BR formulas", () => {
    const { inventoryDashboardRequests_, inventoryDemoRequests_ } = loadInventory();
    const [, stock, history] = inventoryDemoRequests_(2, "pt_BR");
    assert.equal(history.updateCells.rows.length - 1, 22);
    const totals = new Map();
    for (const { values } of history.updateCells.rows.slice(1)) {
        const key = values.slice(2, 5).map(cell => cell.userEnteredValue.stringValue).join("/");
        const sign = values[1].userEnteredValue.stringValue === "Entrada" ? 1 : -1;
        const quantity = values[5].userEnteredValue.numberValue;
        totals.set(key, (totals.get(key) ?? 0) + sign * quantity);
    }
    const balances = stock.updateCells.rows.slice(1).map(({ values }) => {
        const key = values.slice(0, 3).map(cell => cell.userEnteredValue.stringValue).join("/");
        const quantity = values[3].userEnteredValue.numberValue;
        assert.equal(quantity, totals.get(key));
        return quantity;
    });
    assert.equal(balances.length, 10);
    assert.equal(balances.reduce((total, balance) => total + balance, 0), 149);
    const formulas = inventoryDashboardRequests_(3, true, "pt_BR")
        .flatMap(request => request.updateCells?.rows ?? [])
        .flatMap(row => row.values)
        .map(cell => cell.userEnteredValue?.formulaValue ?? "");
    assert.ok(formulas.some(formula => formula.includes("'Dados Demo'!K2:K;'Dados Demo'!G2:G")));
    assert.ok(formulas.some(formula => formula.includes("select Col1, sum(Col2)")));
});
