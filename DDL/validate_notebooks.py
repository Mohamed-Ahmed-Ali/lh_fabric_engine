import os
import json
import sys

def parse_and_compile_notebook(file_path):
    """
    Parses a Jupyter Notebook (.ipynb), extracts and cleans all code cells,
    and runs a syntax compilation check on each cell.
    """
    print(f"Analyzing {file_path}...")
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            notebook = json.load(f)
    except Exception as e:
        print(f"❌ Error reading JSON file {file_path}: {e}")
        return False

    code_cells = []
    cell_idx = 0
    for cell in notebook.get("cells", []):
        if cell.get("cell_type") == "code":
            cell_idx += 1
            source_lines = cell.get("source", [])
            cleaned_lines = []
            for line_no, line in enumerate(source_lines, 1):
                stripped = line.strip()
                # Check for PySpark/Jupyter magic commands or shell executions
                if stripped.startswith("%") or stripped.startswith("!"):
                    # Capture exact leading indentation to prevent IndentationError
                    indent = line[:len(line) - len(line.lstrip())]
                    cleaned_lines.append(f"{indent}pass # MAGIC REMOVED: {stripped}\n")
                else:
                    cleaned_lines.append(line)
            
            cell_code = "".join(cleaned_lines)
            code_cells.append((cell_idx, cell_code))

    has_errors = False
    for idx, code in code_cells:
        if not code.strip():
            continue
        try:
            # Compile using exec mode to capture syntax anomalies
            compile(code, f"{file_path} [Cell {idx}]", "exec")
        except SyntaxError as se:
            print(f"❌ SYNTAX ERROR in {file_path} at Cell {idx}, Line {se.lineno}:")
            print(f"    Message: {se.msg}")
            lines = code.splitlines()
            if se.lineno and se.lineno <= len(lines):
                print(f"    Code: {lines[se.lineno - 1]}")
            has_errors = True
            
    return not has_errors

def main():
    repo_dir = "."
    failed_notebooks = []
    for root, dirs, files in os.walk(repo_dir):
        # Skip hidden directories (.git, .gemini) and checkpoints
        dirs[:] = [d for d in dirs if not d.startswith('.')]
        for file in files:
            if file.endswith('.ipynb'):
                full_path = os.path.join(root, file)
                if '.ipynb_checkpoints' in full_path:
                    continue
                success = parse_and_compile_notebook(full_path)
                if not success:
                    failed_notebooks.append(full_path)

    if failed_notebooks:
        print("\n❌ CI Validation Failed! The following notebooks contain syntax errors:")
        for nb in failed_notebooks:
            print(f"  - {nb}")
        sys.exit(1)
    else:
        print("\n✅ All notebooks successfully validated and compiled without syntax errors!")
        sys.exit(0)

if __name__ == '__main__':
    main()
