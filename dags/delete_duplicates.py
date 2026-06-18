import os
import json
import hashlib
from collections import defaultdict

JSON_FOLDER = r"C:\Users\manin\OneDrive\Desktop\cricet-prediction-project\json_data"

metadata_map = defaultdict(list)
match_no_map = defaultdict(list)
file_hash_map = defaultdict(list)

deleted_files = set()


def get_file_hash(file_path):
    sha = hashlib.sha256()

    with open(file_path, "rb") as f:
        while chunk := f.read(1024 * 1024):
            sha.update(chunk)

    return sha.hexdigest()


print("=" * 80)
print("SCANNING FILES")
print("=" * 80)

# =====================================================
# BUILD ALL MAPS
# =====================================================

for file_name in os.listdir(JSON_FOLDER):

    if not file_name.endswith(".json"):
        continue

    file_path = os.path.join(JSON_FOLDER, file_name)

    try:

        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        info = data.get("info", {})

        # -----------------------------------------
        # MATCH NUMBER
        # -----------------------------------------

        match_no = info.get("match_type_number")

        if match_no:
            match_no_map[match_no].append(file_name)

        # -----------------------------------------
        # METADATA
        # -----------------------------------------

        metadata_key = (
            tuple(sorted(info.get("teams", []))),
            tuple(info.get("dates", [])),
            info.get("venue", ""),
            info.get("match_type", "")
        )

        metadata_map[metadata_key].append(file_name)

        # -----------------------------------------
        # EXACT FILE HASH
        # -----------------------------------------

        file_hash = get_file_hash(file_path)

        file_hash_map[file_hash].append(file_name)

    except Exception as e:
        print(f"ERROR reading {file_name}: {e}")

# =====================================================
# DELETE METADATA DUPLICATES
# =====================================================

print("\n" + "=" * 80)
print("REMOVING METADATA DUPLICATES")
print("=" * 80)

metadata_deleted = 0

for key, files in metadata_map.items():

    if len(files) <= 1:
        continue

    files = sorted(
        files,
        key=lambda x: int(x.replace(".json", ""))
    )

    keep = files[0]

    print(f"\nKEEP: {keep}")

    for duplicate in files[1:]:

        if duplicate in deleted_files:
            continue

        try:

            path = os.path.join(JSON_FOLDER, duplicate)

            if os.path.exists(path):
                os.remove(path)

                deleted_files.add(duplicate)

                metadata_deleted += 1

                print(f"DELETE(METADATA): {duplicate}")

        except Exception as e:
            print(f"FAILED: {duplicate} -> {e}")

# =====================================================
# DELETE MATCH NUMBER DUPLICATES
# =====================================================

print("\n" + "=" * 80)
print("REMOVING MATCH NUMBER DUPLICATES")
print("=" * 80)

match_no_deleted = 0

for match_no, files in match_no_map.items():

    remaining_files = [
        f for f in files
        if f not in deleted_files
    ]

    if len(remaining_files) <= 1:
        continue

    remaining_files = sorted(
        remaining_files,
        key=lambda x: int(x.replace(".json", ""))
    )

    keep = remaining_files[0]

    print(f"\nMATCH NO: {match_no}")
    print(f"KEEP: {keep}")

    for duplicate in remaining_files[1:]:

        try:

            path = os.path.join(JSON_FOLDER, duplicate)

            if os.path.exists(path):
                os.remove(path)

                deleted_files.add(duplicate)

                match_no_deleted += 1

                print(f"DELETE(MATCH_NO): {duplicate}")

        except Exception as e:
            print(f"FAILED: {duplicate} -> {e}")

# =====================================================
# DELETE EXACT FILE DUPLICATES
# =====================================================

print("\n" + "=" * 80)
print("REMOVING EXACT FILE DUPLICATES")
print("=" * 80)

hash_deleted = 0

for hash_key, files in file_hash_map.items():

    remaining_files = [
        f for f in files
        if f not in deleted_files
    ]

    if len(remaining_files) <= 1:
        continue

    remaining_files = sorted(
        remaining_files,
        key=lambda x: int(x.replace(".json", ""))
    )

    keep = remaining_files[0]

    print(f"\nKEEP: {keep}")

    for duplicate in remaining_files[1:]:

        try:

            path = os.path.join(JSON_FOLDER, duplicate)

            if os.path.exists(path):
                os.remove(path)

                deleted_files.add(duplicate)

                hash_deleted += 1

                print(f"DELETE(FILE_HASH): {duplicate}")

        except Exception as e:
            print(f"FAILED: {duplicate} -> {e}")

# =====================================================
# FINAL SUMMARY
# =====================================================

remaining_files = len(
    [
        f
        for f in os.listdir(JSON_FOLDER)
        if f.endswith(".json")
    ]
)

print("\n" + "=" * 80)
print("SUMMARY")
print("=" * 80)

print(f"Metadata Deleted      : {metadata_deleted}")
print(f"Match Number Deleted  : {match_no_deleted}")
print(f"File Hash Deleted     : {hash_deleted}")
print(f"Total Deleted         : {len(deleted_files)}")
print(f"Remaining Files       : {remaining_files}")

print("\nDONE")