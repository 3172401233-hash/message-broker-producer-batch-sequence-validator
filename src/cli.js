#!/usr/bin/env node
import { readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { validateBatchScenario } from './validator.js';
import { formatTextReport } from './format.js';

const HELP = `Usage: batch-sequence-validator [input.json] [--format json|text] [--out output.json]

Reads a scenario JSON file, or stdin when no file is provided.
All broker responses are simulated by the input data.

Examples:
  node src/cli.js examples/partial-retry.json
  node src/cli.js examples/epoch-switch.json --format text
  cat scenario.json | node src/cli.js
`;

function parseArgs(argv) {
  const options = { format: 'json', out: null, inputPath: null, help: false };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === '--help' || arg === '-h') {
      options.help = true;
    } else if (arg === '--format' || arg === '-f') {
      options.format = argv[++index] ?? 'json';
    } else if (arg.startsWith('--format=')) {
      options.format = arg.slice('--format='.length);
    } else if (arg === '--out' || arg === '-o') {
      options.out = argv[++index] ?? null;
    } else if (arg.startsWith('--out=')) {
      options.out = arg.slice('--out='.length);
    } else if (!arg.startsWith('-')) {
      options.inputPath = arg;
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  if (!['json', 'text'].includes(options.format)) {
    throw new Error('--format must be json or text');
  }
  return options;
}

function readStdin() {
  return new Promise((resolve, reject) => {
    let data = '';
    process.stdin.setEncoding('utf8');
    process.stdin.on('data', chunk => { data += chunk; });
    process.stdin.on('end', () => resolve(data));
    process.stdin.on('error', reject);
  });
}

async function main() {
  let options;
  try {
    options = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 2;
    return;
  }

  if (options.help) {
    process.stdout.write(HELP);
    return;
  }

  let rawInput;
  try {
    rawInput = options.inputPath
      ? await readFile(path.resolve(options.inputPath), 'utf8')
      : await readStdin();
  } catch (error) {
    console.error(`Unable to read input: ${error.message}`);
    process.exitCode = 1;
    return;
  }

  let scenario;
  try {
    scenario = JSON.parse(rawInput);
  } catch (error) {
    console.error(`Invalid JSON input: ${error.message}`);
    process.exitCode = 2;
    return;
  }

  let report;
  try {
    report = validateBatchScenario(scenario);
  } catch (error) {
    console.error(`Invalid scenario: ${error.message}`);
    process.exitCode = 2;
    return;
  }

  const output = options.format === 'text' ? formatTextReport(report) : JSON.stringify(report, null, 2);
  if (options.out) {
    await writeFile(path.resolve(options.out), `${output}\n`, 'utf8');
  } else {
    process.stdout.write(`${output}\n`);
  }
}

const invokedPath = process.argv[1] ? path.resolve(process.argv[1]) : null;
const currentPath = fileURLToPath(import.meta.url);
if (invokedPath === currentPath) {
  main().catch(error => {
    console.error(error);
    process.exitCode = 1;
  });
}
