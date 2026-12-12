const INVENTORY_DASHBOARD = "Dashboard";
const INVENTORY_DEMO_DASHBOARD = "Dashboard Demo";
const INVENTORY_DEMO_DATA = "Dados Demo";
const INVENTORY_DASHBOARD_DAYS = 30;
const INVENTORY_ALERT_LIMIT = 25;

function createInventoryDashboard() {
    runInventoryAction_(spreadsheet => {
        if (spreadsheet.getSheetByName(INVENTORY_DASHBOARD)) {
            return 'A aba "Dashboard" já existe.';
        }
        inventorySheet_(spreadsheet, "estoque");
        inventorySheet_(spreadsheet, "transacoes");

        const [id] = availableInventorySheetIds_(spreadsheet, 1);
        const requests = inventoryDashboardRequests_(id, false, spreadsheet.getSpreadsheetLocale());
        Sheets.Spreadsheets.batchUpdate({ requests }, spreadsheet.getId());
        return 'A aba "Dashboard" foi criada.';
    });
}

function createInventoryDemo() {
    runInventoryAction_(spreadsheet => {
        if (spreadsheet.getSheetByName(INVENTORY_DEMO_DATA)
            || spreadsheet.getSheetByName(INVENTORY_DEMO_DASHBOARD)) {
            return 'Já existe uma aba "Dados Demo" ou "Dashboard Demo".';
        }

        const [dataId, dashboardId] = availableInventorySheetIds_(spreadsheet, 2);
        const locale = spreadsheet.getSpreadsheetLocale();
        const requests = [
            ...inventoryDemoRequests_(dataId, locale),
            ...inventoryDashboardRequests_(dashboardId, true, locale),
        ];
        Sheets.Spreadsheets.batchUpdate({ requests }, spreadsheet.getId());
        return 'As abas "Dados Demo" e "Dashboard Demo" foram criadas.';
    });
}

function availableInventorySheetIds_(spreadsheet, count) {
    const used = new Set(spreadsheet.getSheets().map(sheet => sheet.getSheetId()));
    const available = [];
    for (let id = 1; available.length < count; id++) {
        if (!used.has(id)) {
            available.push(id);
        }
    }
    return available;
}

function inventoryFormula_(formula, locale) {
    const format = new Intl.NumberFormat(locale.replace(/_/g, "-"));
    const separator = format.format(1.5).includes(",") ? ";" : ",";
    // Keep commas inside quoted query strings, labels and sheet names.
    const withSeparator = formula.replace(/"[^"]*"|'[^']*'|,/g, part => (
        part === "," ? separator : part
    ));
    return { formulaValue: withSeparator };
}

function inventoryColor_(hex) {
    return {
        red: parseInt(hex.slice(0, 2), 16) / 255,
        green: parseInt(hex.slice(2, 4), 16) / 255,
        blue: parseInt(hex.slice(4, 6), 16) / 255,
    };
}

function inventoryDimension_(sheetId, dimension, startIndex, endIndex, properties) {
    return {
        updateDimensionProperties: {
            range: { sheetId, dimension, startIndex, endIndex },
            properties,
            fields: Object.keys(properties).join(","),
        },
    };
}

function inventoryDashboardRequests_(id, demo, locale) {
    const title = demo ? INVENTORY_DEMO_DASHBOARD : INVENTORY_DASHBOARD;
    const stock = demo ? "'Dados Demo'" : "'estoque'";
    const history = demo ? "'Dados Demo'" : "'transacoes'";
    const category = `${stock}!A2:A`;
    const quantity = `${stock}!D2:D`;
    const when = demo ? `${history}!F2:F` : `${history}!A2:A`;
    const action = demo ? `${history}!G2:G` : `${history}!B2:B`;
    const movementQty = demo ? `${history}!K2:K` : `${history}!F2:F`;
    const formula = value => inventoryFormula_(value, locale);
    const ink = inventoryColor_("163047");
    const green = inventoryColor_("067865");
    const muted = inventoryColor_("465e70");
    const pale = inventoryColor_("e8f4f1");
    const slate = inventoryColor_("edf2f6");
    const white = inventoryColor_("ffffff");
    const grid = (top, bottom, left, right) => inventoryGrid_(id, top, bottom, left, right);

    const requests = [{
        addSheet: {
            properties: {
                sheetId: id,
                title,
                tabColorStyle: { rgbColor: green },
                gridProperties: { rowCount: 65, columnCount: 15, hideGridlines: true },
            },
        },
    }];
    const box = (top, bottom, left, right, value, format) => {
        const range = grid(top, bottom, left, right);
        if (bottom - top > 1 || right - left > 1) {
            requests.push({ mergeCells: { range, mergeType: "MERGE_ALL" } });
        }
        requests.push(inventoryFormat_(range, format));
        requests.push(inventoryValues_(id, top, left, [[value]]));
    };
    const textFormat = (color, fontSize, bold = false) => ({
        fontFamily: "Arial", foregroundColor: color, fontSize, bold,
    });

    const widths = [24, 142, 222, 166, 106, 131, 154, 24];
    widths.forEach((pixelSize, column) => {
        requests.push(inventoryDimension_(id, "COLUMNS", column, column + 1, { pixelSize }));
    });
    requests.push(inventoryDimension_(id, "ROWS", 0, 56, { pixelSize: 24 }));
    requests.push(inventoryDimension_(id, "COLUMNS", 8, 15, { hiddenByUser: true }));

    box(1, 3, 1, 7, "Controle de inventário", {
        backgroundColor: ink,
        textFormat: textFormat(white, 22, true),
        verticalAlignment: "MIDDLE",
        padding: { top: 0, bottom: 0, left: 14, right: 0 },
    });
    box(3, 4, 1, 7, demo
        ? "Demonstração com dados fictícios · fonte Dados Demo"
        : "Saldo e movimentações das abas estoque e transacoes", {
        textFormat: textFormat(muted, 11),
    });
    box(5, 6, 1, 3, "Limite de estoque baixo (unidades)", {
        textFormat: textFormat(ink, 10, true),
    });
    box(5, 6, 3, 4, 5, {
        backgroundColor: pale,
        horizontalAlignment: "CENTER",
        textFormat: textFormat(green, 12, true),
    });
    requests.push({
        setDataValidation: {
            range: grid(5, 6, 3, 4),
            rule: {
                condition: { type: "NUMBER_GREATER_THAN_EQ", values: [{ userEnteredValue: "0" }] },
                strict: true,
                inputMessage: "Informe um número maior ou igual a zero.",
            },
        },
    });
    box(5, 6, 4, 7, `Movimentações dos últimos ${INVENTORY_DASHBOARD_DAYS} dias`, {
        horizontalAlignment: "RIGHT",
        textFormat: textFormat(muted, 10),
    });

    const hasItem = `${category},"<>",${quantity},"<>"`;
    const trendEnd = INVENTORY_DASHBOARD_DAYS + 1;
    const cards = [
        ["Unidades em estoque", `=SUMIF(${category},"<>",${quantity})`],
        ["Itens por local", `=COUNTIF(${category},"<>")`],
        ["Itens sem estoque", `=COUNTIFS(${hasItem},${quantity},0)`],
        [`Unidades recebidas · ${INVENTORY_DASHBOARD_DAYS} dias`, `=SUM(N2:N${trendEnd})`],
        [`Unidades retiradas · ${INVENTORY_DASHBOARD_DAYS} dias`, `=SUM(O2:O${trendEnd})`],
        ["Itens com estoque baixo", `=COUNTIFS(${hasItem},${quantity},">0",${quantity},"<="&$D$6)`],
    ];
    cards.forEach(([label, value], index) => {
        const row = index < 3 ? 7 : 11;
        const column = 1 + index % 3 * 2;
        box(row, row + 1, column, column + 2, label, {
            backgroundColor: slate,
            horizontalAlignment: "CENTER",
            textFormat: textFormat(muted, 10, true),
        });
        box(row + 1, row + 3, column, column + 2, formula(value), {
            backgroundColor: slate,
            horizontalAlignment: "CENTER",
            verticalAlignment: "MIDDLE",
            textFormat: textFormat(ink, 23, true),
        });
    });

    box(27, 28, 1, 7, `Estoque baixo ou zerado · ${INVENTORY_ALERT_LIMIT} menores saldos`, {
        backgroundColor: ink,
        textFormat: textFormat(white, 12, true),
        verticalAlignment: "MIDDLE",
        padding: { top: 0, bottom: 0, left: 8, right: 0 },
    });
    requests.push(inventoryFormat_(grid(29, 30, 1, 5), {
        backgroundColor: slate,
        textFormat: textFormat(ink, 10, true),
    }));
    requests.push(inventoryValues_(id, 29, 1, [["Categoria", "Item", "Localização", "Unidades"]]));
    requests.push(inventoryValues_(id, 30, 1, [[formula(
        `=IFNA(ARRAY_CONSTRAIN(SORT(FILTER(${stock}!A2:D,${category}<>"",`
        + `ISNUMBER(${quantity}),${quantity}<=$D$6),4,TRUE),${INVENTORY_ALERT_LIMIT},4),`
        + '"Nenhum item no limite")'
    )]]));
    requests.push({
        addConditionalFormatRule: {
            index: 0,
            rule: {
                ranges: [grid(30, 30 + INVENTORY_ALERT_LIMIT, 1, 5)],
                booleanRule: {
                    condition: {
                        type: "CUSTOM_FORMULA",
                        values: [{ userEnteredValue: formula(
                            "=AND(ISNUMBER($E31),$E31=0)"
                        ).formulaValue }],
                    },
                    format: { backgroundColor: inventoryColor_("fdf0e5") },
                },
            },
        },
    });

    const byCategory = 'select Col1, sum(Col2) where Col1 is not null and Col2 > 0 '
        + "group by Col1 order by sum(Col2) desc limit 8 label Col1 'Categoria', "
        + "sum(Col2) 'Unidades'";
    requests.push(inventoryValues_(id, 0, 9, [[formula(
        `=IFNA(QUERY(ARRAYFORMULA(HSTACK(LOWER(TRIM(${category})),${quantity})),`
        + `"${byCategory}",0),HSTACK("Categoria","Unidades"))`
    )]]));
    const daily = [["Dia", "Entradas", "Saídas"]];
    for (let day = 0; day < INVENTORY_DASHBOARD_DAYS; day++) {
        const date = `M${day + 2}`;
        const dailyTotal = type => formula(
            `=SUMIFS(${movementQty},${action},"${type}",`
            + `${when},">="&${date},${when},"<"&(${date}+1))`
        );
        daily.push([
            formula(`=TODAY()-${INVENTORY_DASHBOARD_DAYS - 1 - day}`),
            dailyTotal("Entrada"),
            dailyTotal("Saída"),
        ]);
    }
    requests.push(inventoryValues_(id, 0, 12, daily));
    requests.push(inventoryFormat_(grid(1, daily.length, 12, 13), {
        numberFormat: { type: "DATE", pattern: "dd/mm" },
    }));
    requests.push(inventoryChart_(id, {
        title: "Estoque por categoria · até 8",
        chartType: "BAR",
        endRow: 9,
        columns: [9, 10],
        colors: [green],
        anchor: { column: 1, offset: 0, width: 450 },
    }));
    requests.push(inventoryChart_(id, {
        title: "Movimentações · unidades por dia",
        chartType: "LINE",
        endRow: daily.length,
        columns: [12, 13, 14],
        colors: [green, inventoryColor_("ba6134")],
        anchor: { column: 3, offset: 108, width: 448 },
    }));
    return requests;
}

function inventoryChart_(sheetId, options) {
    const { title, chartType, endRow, columns, colors, anchor } = options;
    const data = column => ({
        sourceRange: { sources: [inventoryGrid_(sheetId, 0, endRow, column, column + 1)] },
    });
    return {
        addChart: {
            chart: {
                spec: {
                    title,
                    fontName: "Arial",
                    hiddenDimensionStrategy: "SHOW_ALL",
                    basicChart: {
                        chartType,
                        domains: [{ domain: data(columns[0]) }],
                        series: columns.slice(1).map((column, index) => ({
                            series: data(column),
                            targetAxis: "LEFT_AXIS",
                            colorStyle: { rgbColor: colors[index] },
                        })),
                        headerCount: 1,
                        legendPosition: colors.length === 1 ? "NO_LEGEND" : "BOTTOM_LEGEND",
                    },
                },
                position: {
                    overlayPosition: {
                        anchorCell: { sheetId, rowIndex: 15, columnIndex: anchor.column },
                        offsetXPixels: anchor.offset,
                        offsetYPixels: 0,
                        widthPixels: anchor.width,
                        heightPixels: 253,
                    },
                },
            },
        },
    };
}

function inventoryDemoRequests_(id, locale) {
    const movements = [
        [43, "Entrada", "limpeza", "Detergente neutro", "A-01", 48],
        [41, "Entrada", "limpeza", "Desinfetante", "A-01", 12],
        [38, "Entrada", "expediente", "Papel A4", "B-02", 24],
        [36, "Entrada", "expediente", "Caneta azul", "B-01", 60],
        [33, "Entrada", "manutenção", "Fita isolante", "C-01", 14],
        [29, "Entrada", "limpeza", "Luvas", "A-03", 20],
        [27, "Entrada", "expediente", "Envelopes", "B-03", 30],
        [25, "Entrada", "manutenção", "Lâmpada LED", "C-02", 18],
        [23, "Entrada", "equipamentos", "Filtro de linha", "D-01", 10],
        [21, "Entrada", "equipamentos", "Cabo HDMI", "D-02", 16],
        [19, "Saída", "limpeza", "Desinfetante", "A-01", 9, "Unidade Alfa"],
        [16, "Entrada", "expediente", "Caneta azul", "B-01", 20],
        [12, "Saída", "expediente", "Papel A4", "B-02", 20, "Unidade Beta"],
        [10, "Entrada", "limpeza", "Detergente neutro", "A-01", 12],
        [9, "Saída", "manutenção", "Fita isolante", "C-01", 14, "Unidade Alfa"],
        [7, "Saída", "equipamentos", "Cabo HDMI", "D-02", 12, "Unidade Gama"],
        [6, "Saída", "limpeza", "Luvas", "A-03", 20, "Unidade Beta"],
        [4, "Saída", "manutenção", "Lâmpada LED", "C-02", 6, "Unidade Gama"],
        [3, "Saída", "expediente", "Caneta azul", "B-01", 26, "Unidade Alfa"],
        [2, "Saída", "equipamentos", "Filtro de linha", "D-01", 3, "Unidade Gama"],
        [1, "Saída", "expediente", "Envelopes", "B-03", 5, "Unidade Beta"],
        [0, "Saída", "limpeza", "Detergente neutro", "A-01", 20, "Unidade Alfa"],
    ];
    const stock = new Map();
    const history = [[
        "Data", "Tipo", "Categoria", "Item", "Localização", "Quantidade", "Destino", "Origem",
    ]];
    for (const [daysAgo, action, category, name, location, quantity, destination] of movements) {
        const item = [category, name, location];
        const key = inventoryKey_(item);
        const previous = stock.get(key)?.[3] ?? 0;
        const change = quantity * INVENTORY_MOVEMENTS[action].direction;
        const balance = sumInventoryQuantity_(previous, change);
        stock.set(key, [...item, balance]);
        history.push([
            inventoryFormula_(`=TODAY()-${daysAgo}`, locale), action, ...item, quantity,
            destination ?? "", "Demonstração",
        ]);
    }

    const idRange = (top, bottom, left, right) => inventoryGrid_(id, top, bottom, left, right);
    const headers = {
        backgroundColor: inventoryColor_("e8f4f1"),
        textFormat: { foregroundColor: inventoryColor_("163047"), bold: true },
    };
    const balances = [["Categoria", "Item", "Localização", "Quantidade"], ...stock.values()];
    return [
        { addSheet: { properties: {
            sheetId: id,
            title: INVENTORY_DEMO_DATA,
            gridProperties: { rowCount: 48, columnCount: 13, frozenRowCount: 1 },
        } } },
        inventoryValues_(id, 0, 0, balances),
        inventoryValues_(id, 0, 5, history),
        inventoryFormat_(idRange(0, 1, 0, 4), headers),
        inventoryFormat_(idRange(0, 1, 5, 13), headers),
        inventoryFormat_(idRange(1, history.length, 5, 6), {
            numberFormat: { type: "DATE", pattern: "dd/mm/yyyy" },
        }),
        inventoryDimension_(id, "COLUMNS", 1, 2, { pixelSize: 164 }),
        inventoryDimension_(id, "COLUMNS", 4, 5, { pixelSize: 24 }),
        inventoryDimension_(id, "COLUMNS", 8, 9, { pixelSize: 164 }),
        inventoryDimension_(id, "COLUMNS", 10, 13, { pixelSize: 122 }),
    ];
}
