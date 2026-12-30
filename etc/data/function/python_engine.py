import ast
import keyword
import sys
import json
import logging
import unicodedata

# Configure logging
logging.basicConfig(filename='python_engine.log', level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def parse_body(routine_body):
    # A body without a real newline separates its lines with the two characters backslash and n,
    # as in the CLI examples (--def "c=a*b\nreturn c").
    if '\n' not in routine_body.rstrip('\r\n'):
        routine_body = routine_body.replace('\\n', '\n')
    try:
        return ast.parse(routine_body, filename='<routine_definition>').body
    except IndentationError as original:
        # A body indented as a whole parses inside an indented block, with its strings and
        # comments kept as written. Any statement outside that block means the body is malformed.
        try:
            wrapped = ast.parse("if 1:\n" + routine_body, filename='<routine_definition>')
        except SyntaxError:
            raise original from None
        block = wrapped.body[0] if len(wrapped.body) == 1 else None
        if not isinstance(block, ast.If) or block.orelse:
            raise original from None
        return block.body

def python_name(func_name):
    # Unity Catalog accepts function names that Python does not, such as get-weather, 2fa_check
    # or lambda. Such a function is defined under a stand-in name; any other keeps its own, so a
    # body can still call the function by name. __debug__ is an identifier that Python does not let
    # any code define.
    if (
        func_name.isidentifier()
        and not keyword.iskeyword(func_name)
        and func_name != '__debug__'
        and unicodedata.normalize('NFKC', func_name) == func_name
    ):
        return func_name
    return '_uc_function'

def define_function(func_name, routine_body, param_names):
    name = python_name(func_name)
    func_def = ast.parse(f"def {name}({', '.join(param_names)}):\n    pass")
    body = parse_body(routine_body)
    # An empty or comment-only body parses to no statements.
    if not body:
        raise SyntaxError("the routine definition has no statements")
    func_def.body[0].body = body
    # The function gets a copy of this module's globals, so a function named like one of them,
    # such as json or logging, does not replace what this script uses.
    namespace = dict(globals())
    exec(compile(func_def, '<routine_definition>', 'exec'), namespace)
    return namespace[name]

def execute_function(func_name, routine_body, params_str, args_str):
    try:
        # Split the parameter names and argument values
        param_names = params_str.split(', ')
        args = json.loads(args_str)

        # Log the inputs
        logging.info(f"Executing function '{func_name}' with parameters {param_names} and arguments {args}")

        function = define_function(func_name, routine_body, param_names)

        # Execute the function with the provided arguments
        result = function(*args)

        # Log the result
        logging.info(f"Result of function '{func_name}': {result}")

        return result
    except Exception as e:
        logging.error(f"Error executing function '{func_name}': {str(e)}")
        raise

if __name__ == "__main__":
    if len(sys.argv) < 5:
        print("Usage: python_engine.py <func_name> <routine_body> <params> <args>")
        sys.exit(1)

    func_name = sys.argv[1]
    routine_body = sys.argv[2]
    params_str = sys.argv[3]
    args_str = sys.argv[4]

    try:
        print(json.dumps(execute_function(func_name, routine_body, params_str, args_str)))
    except Exception as e:
        print(f"{type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(1)
