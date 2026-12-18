const fs = require("node:fs/promises");
const path = require("node:path");
const { JWT } = require("google-auth-library");

const SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets";

class DagConfSheet {
  constructor({ spreadsheetId, sheetName, credentialsPath, clientKey }) {
    this.url = "https://sheets.googleapis.com/v4/spreadsheets/" + encodeURIComponent(spreadsheetId);
    this.sheetName = sheetName;
    this.credentialsPath = credentialsPath;
    this.clientKey = clientKey;
  }

  async request(options) {
    if (!this.auth) {
      if (!this.credentialsPath) throw new Error("Missing Sheets credentials");
      const file = path.resolve(__dirname, "..", this.credentialsPath);
      const json = JSON.parse(await fs.readFile(file, "utf8"));
      const account = this.clientKey ? json.clients?.[this.clientKey] : json;
      if (account?.type !== "service_account" || !account.client_email || !account.private_key) {
        throw new Error("Invalid Sheets service account");
      }
      this.auth = new JWT({
        email: account.client_email,
        key: account.private_key,
        scopes: [SHEETS_SCOPE],
      });
    }
    // Do not propagate a Google error object: it can contain request headers.
    try {
      const response = await this.auth.request({ ...options, retry: false, timeout: 15000 });
      return response.data;
    } catch (cause) {
      throw Object.assign(new Error("Google Sheets request failed"), {
        code: cause.response?.status || "GOOGLE_REQUEST_FAILED",
      });
    }
  }

  async read() {
    // One request includes the tab id, current grid capacity and ordered cell data.
    const data = await this.request({
      url: this.url,
      params: {
        ranges: "'" + this.sheetName.replaceAll("'", "''") + "'!A:D",
        fields: "sheets(properties(sheetId,title,gridProperties(rowCount)),data(rowData(values(userEnteredValue))))",
      },
    });
    const sheet = data.sheets?.[0];
    if (sheet?.properties?.title !== this.sheetName) throw new Error("Unexpected sheet");
    const rows = (sheet.data?.[0]?.rowData || []).map(row =>
      Array.from({ length: 4 }, (_, index) => {
        const value = row.values?.[index]?.userEnteredValue;
        if (value?.formulaValue || value?.errorValue) throw new Error("Expected plain text");
        return String(value?.stringValue ?? value?.numberValue ?? value?.boolValue ?? "");
      }));
    return {
      sheetId: sheet.properties.sheetId,
      rowCount: sheet.properties.gridProperties.rowCount,
      rows,
    };
  }

  async write(sheet, changed) {
    if (!changed.length) return;
    const { sheetId, rows, rowCount } = sheet;
    const requests = [];
    if (rows.length > rowCount) {
      requests.push({
        appendDimension: { sheetId, dimension: "ROWS", length: rows.length - rowCount },
      });
    }
    // Only touch this DAG's A:D rows. Explicit stringValue keeps e.g. '=...' literal.
    // Empty cells clear removed fields without shifting any other DAG's addresses.
    for (const index of changed) {
      const values = rows[index].map(value => value ? {
        userEnteredValue: { stringValue: value },
      } : {});
      requests.push({
        updateCells: {
          start: { sheetId, rowIndex: index, columnIndex: 0 },
          rows: [{ values }],
          fields: "userEnteredValue",
        },
      }, {
        repeatCell: {
          range: { sheetId, startRowIndex: index, endRowIndex: index + 1,
            startColumnIndex: 0, endColumnIndex: 4 },
          cell: { userEnteredFormat: { wrapStrategy: "WRAP", verticalAlignment: "TOP" } },
          fields: "userEnteredFormat(wrapStrategy,verticalAlignment)",
        },
      }, {
        autoResizeDimensions: {
          dimensions: { sheetId, dimension: "ROWS", startIndex: index, endIndex: index + 1 },
        },
      });
    }
    await this.request({
      url: this.url + ":batchUpdate", method: "POST",
      data: { requests, includeSpreadsheetInResponse: false },
    });
  }
}

module.exports = { DagConfSheet };
