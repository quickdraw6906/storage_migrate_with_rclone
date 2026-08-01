import re
from collections import Counter

file_path = '/Users/sean/dropbox_drive/file_list.txt'
pattern = re.compile(r'\.(.*),[0-9]')

counter = Counter()
total_lines = 0
matched_lines = 0

with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
    for line in f:
        total_lines += 1
        line = line.strip()
        m = pattern.search(line)
        if m:
            matched_lines += 1
            counter[m.group(1)] += 1

print(f"Total lines: {total_lines}")
print(f"Matched lines: {matched_lines}")
print("\nTop 50 Matched Extensions/Groups:")
for ext, count in counter.most_common(50):
    print(f"{ext}: {count}")

print(f"\nUnique values: {len(counter)}")
