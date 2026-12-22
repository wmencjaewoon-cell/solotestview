import sys
import re

def modify_file(input_path, output_path):
    with open(input_path, 'r') as f:
        lines = f.readlines()

    # 1. Insert globals before class MarketManager
    # Find the line index of 'class MarketManager'
    insert_idx = None
    for i, line in enumerate(lines):
        if line.strip().startswith('class MarketManager'):
            insert_idx = i
            break
    if insert_idx is None:
        raise ValueError('Could not find class MarketManager')
    globals_lines = [
        '# ----------------------------\n',
        '# In-memory latest ticker store (thread-safe)\n',
        '# ----------------------------\n',
        'latest_ticker_store = {}\n',
        'latest_ticker_lock = threading.Lock()\n',
        '\n'
    ]
    lines = lines[:insert_idx] + globals_lines + lines[insert_idx:]

    # 2. Modify _on_message method
    # Find the start and end of _on_message method
    # We'll find the line with 'def _on_message(self, ws, msg):'
    start_idx = None
    for i, line in enumerate(lines):
        if line.strip().startswith('def _on_message(self, ws, msg):'):
            start_idx = i
            break
    if start_idx is None:
        raise ValueError('Could not find _on_message method')
    # Find the end of the method: look for the next line that starts with 'def ' or '@app.get' or end of file, with same indentation level as the def line.
    # The def line is at indent 0 (since it's at top level? Actually it's inside a class, so it's indented.
    # We'll find the line where the indentation returns to the same level as the def line (i.e., less than the def line's indentation) and the line is not empty.
    base_indent = len(lines[start_idx]) - len(lines[start_idx].lstrip())
    end_idx = None
    for i in range(start_idx + 1, len(lines)):
        if lines[i].strip() == '':
            continue
        indent = len(lines[i]) - len(lines[i].lstrip())
        if indent <= base_indent and not lines[i].startswith(' ') and not lines[i].startswith('\t'):
            end_idx = i
            break
    if end_idx is None:
        end_idx = len(lines)
    # Now we have lines[start_idx:end_idx] as the method.
    # We'll replace this slice with a new version.
    # We'll construct the new method by modifying the original lines.
    # Instead of rewriting the whole method, we'll just adjust the relevant part.
    # We'll find within the method the lines:
    #         # Store latest ticker in Redis
    #         if redis_client and isinstance(data, dict) and "code" in data:
    # We'll insert the storage lines after the payload definition and before the redis_client.set line.
    # We'll do a line-by-line replacement within the slice.
    in_method = False
    new_lines = []
    for i in range(start_idx, end_idx):
        line = lines[i]
        new_lines.append(line)
        # We want to insert after the payload definition and before the redis_client.set line.
        # We'll look for the line that contains 'payload = {' (the start of the payload dict)
        # and then after the closing brace of the payload, we will insert our storage lines.
        # However, it's easier to insert after the line that ends with '},' (the end of the payload dict) and before the line that contains 'redis_client.set'.
        # We'll do a simple approach: after we see the line that contains 'redis_client.set(f\"ticker:{market}\", json.dumps(payload))', we will insert our storage lines just before it.
        # But we need to ensure we have the market and payload variables defined.
        # We'll instead insert after the line that ends with '},' (the line that closes the payload dict) and before the line that contains 'redis_client.set'.
        # Let's find the line that contains 'redis_client.set'.
        if 'redis_client.set' in line:
            # Insert before this line
            indent = len(line) - len(line.lstrip())
            indent_str = ' ' * indent
            new_lines.insert(-1, f'{indent_str}with latest_ticker_lock:\n')
            new_lines.insert(-1, f'{indent_str}    latest_ticker_store[market] = payload\n')
            # We inserted two lines, so we need to adjust the index for future insertions? We'll just break after first occurrence.
            # We'll break after inserting for the first occurrence.
            # We'll set a flag to avoid inserting again.
            inserted = True
            # We'll break out of the loop for this method? Actually we need to continue adding the rest of the lines.
            # We'll just continue; we will not insert again.
            # We'll set a flag to skip further insertions.
            inserted = True
            # We'll not break; we just need to ensure we don't insert again.
            # We'll set a flag and skip further insertions for this method.
            # We'll add a flag variable outside the loop.
            pass
        new_lines.append(line)
    # Actually the above approach is messy. Let's instead do a simpler approach: we will replace the entire _on_message method with a corrected version that we construct from the original lines but with the storage lines moved.
    # Given the time, we will instead write a new _on_message method from scratch using the original logic but with the storage lines moved.
    # We'll replace the entire slice with a new method string.
    # Let's construct the new method lines:
    new_method = [
        '    def _on_message(self, ws, msg):\n',
        '        try:\n',
        '            data = json.loads(msg)\n',
        '            # Compute latency if timestamp present\n',
        '            latency = None\n',
        '            if isinstance(data, dict):\n',
        '                if \"timestamp\" in data and isinstance(data[\"timestamp\"], (int, float)):\n',
        '                    latency = time.time() - data[\"timestamp\"] / 1000.0\n',
        '                elif \"trade_timestamp\" in data:\n',
        '                    latency = time.time() - data[\"trade_timestamp\"] / 1000.0\n',
        '            if latency is not None and latency >= 0:\n',
        '                self.metrics.update(latency)\n',
        '            else:\n',
        '                self.metrics.update(0.0)\n',
        '            # Store latest ticker in Redis and in-memory store\n',
        '            if redis_client and isinstance(data, dict) and \"code\" in data:\n',
        '                market = data[\"code\"]\n',
        '                payload = {\n',
        '                    \"market\": market,\n',
        '                    \"trade_price\": data.get(\"trade_price\"),\n',
        '                    \"change_rate\": data.get(\"change_rate\"),\n',
        '                    \"timestamp\": data.get(\"timestamp\")\n',
        '                    or data.get(\"trade_timestamp\")\n',
        '                    or int(time.time() * 1000)\n',
        '                }\n',
        '                with latest_ticker_lock:\n',
        '                    latest_ticker_store[market] = payload\n',
        '                try:\n',
        '                    redis_client.set(f\"ticker:{market}\", json.dumps(payload))\n',
        '                except Exception as e:\n',
        '                    logger.error(f\"Failed to write to Redis for {market}: {e}\")\n',
        '                    self.metrics.error_count += 1\n',
        '        except json.JSONDecodeError:\n',
        '            self.metrics.malformed_count += 1\n',
        '            logger.warning(\"WebSocketManager: Received malformed JSON\")\n',
        '            self.metrics.update(0.0)  # still count as processed\n',
        '        except Exception as e:\n',
        '            self.metrics.error_count += 1\n',
        '            logger.error(f\"WebSocketManager: Error processing message: {e}\", exc_info=True)\n',
        '            self.metrics.update(0.0)  # still count as processed\n',
        '\n'
    ]
    # Replace the slice
    lines = lines[:start_idx] + new_method + lines[end_idx:]

    # 3. Modify the API endpoint for /api/market/{market}
    # Find the line '@app.get(\"/api/market/{market}\")'
    for i, line in enumerate(lines):
        if line.strip() == '@app.get(\"/api/market/{market}\")':
            # Find the end of the function (next @app.get or def or end of file)
            j = i + 1
            while j < len(lines) and not (lines[j].strip().startswith('@app.get') or lines[j].strip().startswith('def ')):
                j += 1
            # Replace lines[i:j] with new endpoint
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
            lines = lines[:i] + new_endpoint + lines[j:]
            break

    # Write back
    with open(output_path, 'w') as f:
        f.writelines(lines)

if __name__ == '__main__':
    modify_file(sys.argv[1], sys.argv[2])
