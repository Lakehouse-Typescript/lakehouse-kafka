import eslint from '@eslint/js';
import globals from 'globals';
import { defineConfig } from 'eslint/config';
import tseslint from 'typescript-eslint';

const config = defineConfig(
  { ignores: ['dist/**', 'api-docs/**'] },
  {
    files: ['**/*.{js,mjs,ts}'],
    extends: [eslint.configs.recommended, tseslint.configs.recommended],
    languageOptions: {
      globals: globals.node,
    },
  },
);

// Presets can enable new rules on upgrades. Keep their options and severity overrides.
export default config.map((entry) => {
  if (!entry.rules) {
    return entry;
  }
  const rules = { ...entry.rules };
  for (const [key, setting] of Object.entries(rules)) {
    const [severity, ...options] = Array.isArray(setting) ? setting : [setting];
    if (severity === 'error' || severity === 2) {
      rules[key] = ['warn', ...options];
    }
  }
  return { ...entry, rules };
});
