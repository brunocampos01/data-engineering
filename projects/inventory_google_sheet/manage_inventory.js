const INVENTORY_INPUT_ROW = 6;
const INVENTORY_MOVEMENTS = {
    Entrada: { sheet: "entradas", columns: 4, direction: 1 },
    "Saída": { sheet: "saidas", columns: 5, direction: -1 },
};

function onOpen() {
    SpreadsheetApp.getUi().createMenu("Inventário")
        .addItem("Registrar entradas", "addItemInventory")
        .addItem("Registrar saídas", "dropItemInventory")
        .addSeparator()
        .addItem("Criar painel", "createInventoryDashboard")
        .addItem("Criar demonstração", "createInventoryDemo")
        .addToUi();
}

function addItemInventory() {
    runInventoryAction_(spreadsheet => recordMovement_(spreadsheet, "Entrada"));
}

function dropItemInventory() {
    runInventoryAction_(spreadsheet => recordMovement_(spreadsheet, "Saída"));
}

function runInventoryAction_(action) {
    const ui = SpreadsheetApp.getUi();
    const lock = LockService.getDocumentLock();
    if (!lock.tryLock(10000)) {
        ui.alert("O inventário está ocupado. Tente novamente em instantes.");
        return;
    }

    let message;
    try {
        if (typeof Sheets === "undefined") {
            throw new Error("Ative o serviço avançado Google Sheets API no Apps Script.");
        }
        message = action(SpreadsheetApp.getActiveSpreadsheet());
    } catch (error) {
        console.error(error);
        message = error.message || String(error);
    } finally {
        lock.releaseLock();
    }
    ui.alert(message);
}

function inventorySheet_(spreadsheet, name) {
    const sheet = spreadsheet.getSheetByName(name);
    if (!sheet) {
        throw new Error(`A aba "${name}" não foi encontrada.`);
    }
    return sheet;
}

function readInventoryRows_(sheet, startRow, columns) {
    const rowCount = sheet.getLastRow() - startRow + 1;
    return rowCount > 0 ? sheet.getRange(startRow, 1, rowCount, columns).getValues() : [];
}

function recordMovement_(spreadsheet, type) {
    const movement = INVENTORY_MOVEMENTS[type];
    const form = inventorySheet_(spreadsheet, movement.sheet);
    const stock = inventorySheet_(spreadsheet, "estoque");
    const history = inventorySheet_(spreadsheet, "transacoes");
    const submitted = parseSubmittedRows_(
        readInventoryRows_(form, INVENTORY_INPUT_ROW, movement.columns), movement.columns === 5
    );
    const stockRows = readInventoryRows_(stock, 2, 4);
    const user = Session.getActiveUser().getEmail() || "usuário desconhecido";
    const now = inventorySheetDate_(new Date(), spreadsheet.getSpreadsheetTimeZone());
    const plan = planInventoryMovement_(stockRows, submitted, movement.direction, now, user);
    const requests = movementRequests_(form, stock, history, submitted, plan, type, now, user);

    // Commit the balance, history and input clearing in one atomic request.
    Sheets.Spreadsheets.batchUpdate({ requests }, spreadsheet.getId());
    return `${type} registrada. Linhas processadas: ${submitted.length}.`;
}

function inventoryText_(value) {
    if (typeof value !== "string" && !Number.isFinite(value)) {
        return "";
    }
    return String(value).trim().normalize("NFC");
}

function blankInventoryRow_(row) {
    return row.every(value => value == null || (typeof value === "string" && !value.trim()));
}

function inventoryQuantity_(value) {
    if (typeof value === "number") {
        return value;
    }
    if (typeof value === "string"
        && /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(value.trim())) {
        return Number(value);
    }
    return NaN;
}

function parseSubmittedRows_(rows, needsDestination) {
    const parsed = [];
    const labels = ["Categoria", "Nome do Item", "Localização Almox"];
    rows.forEach((row, index) => {
        if (blankInventoryRow_(row)) {
            return;
        }

        const rowNumber = INVENTORY_INPUT_ROW + index;
        const item = row.slice(0, 3).map(inventoryText_);
        item.forEach((value, column) => {
            if (!value) {
                throw new Error(`Linha ${rowNumber}. Preencha "${labels[column]}".`);
            }
        });

        const quantity = inventoryQuantity_(row[3]);
        if (!Number.isFinite(quantity) || quantity <= 0) {
            throw new Error(`Linha ${rowNumber}. Informe uma quantidade numérica maior que zero.`);
        }

        const destination = needsDestination ? inventoryText_(row[4]) : "";
        if (needsDestination && !destination) {
            throw new Error(`Linha ${rowNumber}. Preencha "Unidade Destino".`);
        }
        parsed.push({ rowIndex: rowNumber - 1, item, quantity, destination });
    });

    if (!parsed.length) {
        throw new Error("Preencha pelo menos uma linha a partir da linha 6.");
    }
    return parsed;
}

function inventoryKey_(item) {
    return JSON.stringify(item.map(value => value.toLowerCase()));
}

function sumInventoryQuantity_(left, right) {
    // Follow spreadsheet precision to remove binary rounding residue from decimal quantities.
    const total = Number((left + right).toPrecision(15));
    if (!Number.isFinite(total)) {
        throw new Error("A quantidade total ultrapassou o limite numérico.");
    }
    return total;
}

function planInventoryMovement_(stockRows, submitted, direction, now, user) {
    const requested = new Map();
    for (const { item, quantity } of submitted) {
        const key = inventoryKey_(item);
        const group = requested.get(key) || { item, quantity: 0, balance: 0, rows: [] };
        group.quantity = sumInventoryQuantity_(group.quantity, quantity);
        requested.set(key, group);
    }

    stockRows.forEach((row, index) => {
        const group = requested.get(inventoryKey_(row.slice(0, 3).map(inventoryText_)));
        if (!group) {
            return;
        }

        const quantity = inventoryQuantity_(row[3]);
        if (!Number.isFinite(quantity) || quantity < 0) {
            throw new Error(`Estoque, linha ${index + 2}. Corrija o saldo antes de registrar.`);
        }
        group.balance = sumInventoryQuantity_(group.balance, quantity);
        group.rows.push(index + 1);
    });

    const balances = [];
    const duplicates = [];
    const newItems = [];
    for (const { item, quantity, balance, rows } of requested.values()) {
        if (direction < 0 && !rows.length) {
            throw new Error(`Item sem cadastro no estoque: ${item.join(" / ")}.`);
        }
        if (direction < 0 && quantity > balance) {
            throw new Error(
                `Saldo insuficiente para ${item.join(" / ")}. `
                + `Pedido: ${quantity}. Saldo: ${balance}.`
            );
        }

        const updated = sumInventoryQuantity_(balance, quantity * direction);
        if (rows.length) {
            balances.push({ rowIndex: rows[0], values: [updated] });
            duplicates.push(...rows.slice(1));
        } else {
            newItems.push([...item, updated, now, user]);
        }
    }
    return { balances, duplicates, newItems };
}

function movementRequests_(form, stock, history, submitted, plan, type, now, user) {
    const stockId = stock.getSheetId();
    const logId = history.getSheetId();
    const logStart = Math.max(1, history.getLastRow());
    const stockStart = Math.max(1, stock.getLastRow());
    const logRows = submitted.map(({ item, quantity, destination }) => (
        [now, type, ...item, quantity, destination, user]
    ));

    const requests = [];
    ensureInventoryRows_(requests, history, logStart + logRows.length);
    if (plan.newItems.length) {
        ensureInventoryRows_(requests, stock, stockStart + plan.newItems.length);
        requests.push(inventoryValues_(stockId, stockStart, 0, plan.newItems));
        requests.push(inventoryDateFormat_(stockId, stockStart, plan.newItems.length, 4));
    }

    requests.push(...inventoryRowUpdates_(stockId, 3, plan.balances));
    requests.push(...inventoryClearRows_(stockId, 6, plan.duplicates));
    requests.push(inventoryValues_(logId, logStart, 0, logRows));
    requests.push(inventoryDateFormat_(logId, logStart, logRows.length, 0));
    requests.push(...inventoryClearRows_(
        form.getSheetId(), INVENTORY_MOVEMENTS[type].columns,
        submitted.map(({ rowIndex }) => rowIndex)
    ));
    return requests;
}

function ensureInventoryRows_(requests, sheet, requiredRows) {
    const missing = requiredRows - sheet.getMaxRows();
    if (missing > 0) {
        requests.push({
            appendDimension: { sheetId: sheet.getSheetId(), dimension: "ROWS", length: missing },
        });
    }
}

function inventoryRowRuns_(rows) {
    const runs = [];
    for (const row of rows.slice().sort((left, right) => left.rowIndex - right.rowIndex)) {
        const previous = runs[runs.length - 1];
        if (previous && row.rowIndex === previous.start + previous.rows.length) {
            previous.rows.push(row);
        } else {
            runs.push({ start: row.rowIndex, rows: [row] });
        }
    }
    return runs;
}

function inventoryRowUpdates_(sheetId, column, updates) {
    return inventoryRowRuns_(updates).map(({ start, rows }) => (
        inventoryValues_(sheetId, start, column, rows.map(({ values }) => values))
    ));
}

function inventoryClearRows_(sheetId, width, indices) {
    return inventoryRowRuns_(indices.map(rowIndex => ({ rowIndex }))).map(({ start, rows }) => ({
        repeatCell: {
            range: inventoryGrid_(sheetId, start, start + rows.length, 0, width),
            cell: {},
            fields: "userEnteredValue",
        },
    }));
}

function inventoryGrid_(sheetId, startRowIndex, endRowIndex, startColumnIndex, endColumnIndex) {
    return { sheetId, startRowIndex, endRowIndex, startColumnIndex, endColumnIndex };
}

function inventoryValues_(sheetId, rowIndex, columnIndex, values) {
    return {
        updateCells: {
            start: { sheetId, rowIndex, columnIndex },
            rows: values.map(row => ({
                values: row.map(value => {
                    if (value === "" || value == null) {
                        return {};
                    }

                    if (typeof value === "object") {
                        return { userEnteredValue: value };
                    }
                    const key = typeof value === "number" ? "numberValue" : "stringValue";
                    return { userEnteredValue: { [key]: value } };
                }),
            })),
            fields: "userEnteredValue",
        },
    };
}

function inventoryFormat_(range, userEnteredFormat, fields = "userEnteredFormat") {
    return { repeatCell: { range, cell: { userEnteredFormat }, fields } };
}

function inventoryDateFormat_(sheetId, startRow, length, column) {
    return inventoryFormat_(
        inventoryGrid_(sheetId, startRow, startRow + length, column, column + 1),
        { numberFormat: { type: "DATE_TIME", pattern: "yyyy-mm-dd hh:mm:ss" } },
        "userEnteredFormat.numberFormat"
    );
}

function inventorySheetDate_(date, timeZone) {
    const local = Utilities.formatDate(date, timeZone, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
    return Date.parse(local) / 86400000 + 25569;
}
