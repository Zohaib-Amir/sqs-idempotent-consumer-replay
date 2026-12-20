const shared = {
  testEnvironment: 'node',
  extensionsToTreatAsEsm: ['.ts'],
  moduleNameMapper: { '^(\\.{1,2}/.*)\\.js$': '$1' },
  transform: { '^.+\\.ts$': ['ts-jest', { useESM: true }] },
};

/** @type {import('jest').Config} */
export default {
  projects: [
    { ...shared, displayName: 'unit', testRegex: 'test[/\\\\](?!infra\\.).+\\.test\\.ts$' },
    { ...shared, displayName: 'infra', testRegex: 'test[/\\\\]infra\\.test\\.ts$' },
  ],
};
