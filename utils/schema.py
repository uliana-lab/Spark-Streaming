import csv, json

# Turn each CSV row into one JSON line
with open("data/transactions.csv") as f, open("data/transactions.json", "w") as out:
    for row in csv.DictReader(f):
        row["amount"] = float(row["amount"])  # text -> number
        out.write(json.dumps(row) + "\n")