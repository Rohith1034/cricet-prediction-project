import os
import json
import hashlib
from collections import defaultdict


JSON_FOLDER = r"C:\Users\manin\OneDrive\Desktop\cricet-prediction-project\json_data"


match_no_map = defaultdict(list)
metadata_map = defaultdict(list)
delivery_hash_map = defaultdict(list)

def generate_delivery_hash(data):
    balls = []

    for innings in data.get("innings", []):
        for over in innings.get("overs", []):
            over_no = over.get("over")

            for ball_idx, delivery in enumerate(over.get("deliveries", []), start=1):

                batter = delivery.get("batter", "")
                bowler = delivery.get("bowler", "")

                runs = (
                    delivery.get("runs", {})
                    .get("total", 0)
                )

                wicket = ""

                if "wickets" in delivery:
                    wicket = delivery["wickets"][0].get("kind", "")

                balls.append(
                    f"{over_no}.{ball_idx}|{batter}|{bowler}|{runs}|{wicket}"
                )

    match_string = "\n".join(balls)

    return hashlib.sha256(
        match_string.encode("utf-8")
    ).hexdigest()


for file_name in os.listdir(JSON_FOLDER):

    if not file_name.endswith(".json"):
        continue

    file_path = os.path.join(JSON_FOLDER, file_name)

    try:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        info = data.get("info", {})

        # -----------------------------------
        # 1. Match Number Duplicate Check
        # -----------------------------------

        match_no = info.get("match_type_number")

        if match_no:
            match_no_map[match_no].append(file_name)

        # -----------------------------------
        # 2. Metadata Duplicate Check
        # -----------------------------------

        metadata_key = (
            tuple(sorted(info.get("teams", []))),
            tuple(info.get("dates", [])),
            info.get("venue", ""),
            info.get("match_type", "")
        )

        metadata_map[metadata_key].append(file_name)

        # -----------------------------------
        # 3. Ball-by-Ball Duplicate Check
        # -----------------------------------

        delivery_hash = generate_delivery_hash(data)

        delivery_hash_map[delivery_hash].append(file_name)

    except Exception as e:
        print(f"Error reading {file_name}: {e}")

# ==================================================
# MATCH NUMBER DUPLICATES
# ==================================================

print("\n" + "=" * 80)
print("MATCH NUMBER DUPLICATES")
print("=" * 80)

found = False

for match_no, files in match_no_map.items():

    if len(files) > 1:
        found = True
        print(f"\nMatch Number: {match_no}")
        for f in files:
            print(f"   {f}")

if not found:
    print("No Match Number Duplicates Found")

# ==================================================
# METADATA DUPLICATES
# ==================================================

print("\n" + "=" * 80)
print("METADATA DUPLICATES")
print("=" * 80)

found = False

for key, files in metadata_map.items():

    if len(files) > 1:
        found = True

        teams, dates, venue, match_type = key

        print("\nDuplicate Match:")
        print(f"Teams      : {teams}")
        print(f"Date       : {dates}")
        print(f"Venue      : {venue}")
        print(f"Match Type : {match_type}")

        for f in files:
            print(f"   {f}")

if not found:
    print("No Metadata Duplicates Found")

# ==================================================
# BALL-BY-BALL DUPLICATES
# ==================================================

print("\n" + "=" * 80)
print("BALL-BY-BALL DUPLICATES")
print("=" * 80)

found = False

for hash_key, files in delivery_hash_map.items():

    if len(files) > 1:
        found = True

        print("\nDuplicate Ball-by-Ball Content:")
        for f in files:
            print(f"   {f}")

if not found:
    print("No Ball-by-Ball Duplicates Found")

