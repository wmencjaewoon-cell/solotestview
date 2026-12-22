import sys

def modify_file(path):
    with open(path, 'r') as f:
        lines = f.readlines()

    # Find the line number of 'class MarketManager'
    insert_idx = None
    for i, line in enumerate(lines):
        if line.strip().startswith('class MarketManager'):
            insert_idx = i
            break
    if insert_idx is None:
        raise ValueError('Could not find class MarketManager')

    # Insert global variables before this line
    globals_lines = [
        '# ----------------------------\n',
        '# In-memory latest ticker store (thread-safe)\n',
        '# ----------------------------\n',
        'latest_ticker_store = {}\n',
        'latest_ticker_lock = threading.Lock()\n',
        '\n'
    ]
    # Insert before insert_idx
    lines = lines[:insert_idx] + globals_lines + lines[insert_idx:]

    # Now we need to modify the _on_message method to store to in-memory store
    # We'll find the _on_message method and insert after payload creation and before Redis store.
    # We'll search for the line '# Store latest ticker in Redis'
    for i, line in enumerate(lines):
        if line.strip() == '# Store latest ticker in Redis':
            # We'll insert after the line that creates payload and before this comment.
            # We need to find the line that creates payload. Let's look backwards a few lines.
            # We'll just insert two lines before this line:
            # with latest_ticker_lock:
            #     latest_ticker_store[market] = payload
            # We need to ensure indentation matches the surrounding block.
            # The line before the comment is likely a blank line or the closing brace of the try block.
            # We'll insert at indentation level of 8 spaces (two tabs?) Actually the method is indented with 4 spaces.
            # Let's just insert with the same indentation as the line '# Store latest ticker in Redis'
            indent = len(line) - len(line.lstrip())
            indent_str = ' ' * indent
            lines.insert(i, f'{indent_str}with latest_ticker_lock:\n')
            lines.insert(i+1, f'{indent_str}    latest_ticker_store[market] = payload\n')
            # Note: we inserted two lines, so the index of the comment line has increased by 2.
            # We'll break after first occurrence.
            break

    # Now modify the API endpoint for /api/market/{market}
    # We'll find the line '@app.get("/api/market/{market}")'
    for i, line in enumerate(lines):
        if line.strip() == '@app.get(\"/api/market/{market}\")':
            # We'll replace from this line up to the line before the next '@app.get' or end of function.
            # We'll find the end of the function by looking for the next line that starts with '@app.get' or 'def' or end of file.
            # We'll just replace a block of lines we know.
            # Let's find the next '@app.get' after i.
            j = i + 1
            while j < len(lines) and not lines[j].strip().startswith('@app.get'):
                j += 1
            # Now lines[i:j] is the endpoint to replace.
            # We'll replace with new endpoint.
            new_endpoint = [
                '@app.get(\"/api/market/{market}\")\n',
                'async def get_market(market: str):\n',
                '    # Try in-memory store first\n',
                '    with latest_ticker_lock:\n',
                '        if market in latest_ticker_store:\n',
                '            return latest_ticker_store[market]\n',
                '    # Fallback to Redis\n',
                '    if redis_client:\n',
                '        data = redis_client.get(f\"ticker:{market}\")\n',
                '        if data is not None:\n',
                '            try:\n',
                '                return json.loads(data)\n',
                '            except Exception:\n',
                '                pass\n',
                '    # If not found, return 404\n',
                '    raise HTTPException(status_code=404, detail=\"Market data not found\")\n',
                '\n'
            ]
            # Replace
            lines = lines[:i] + new_endpoint + lines[j:]
            break

    # Write back
    with open(path, 'w') as f:
        f.writelines(lines)

if __name__ == '__main__':
    modify_file(sys.argv[1])
