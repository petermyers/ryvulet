import { GetSecretValueCommand, SecretsManagerClient } from '@aws-sdk/client-secrets-manager';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { clearClients } from '@ryvulet/core';
import { clearSecrets, getSecrets } from '../src/index.ts';

const encoded = (o: object) => Buffer.from(JSON.stringify(o)).toString('base64');

describe('getSecrets', () => {
  const sm = mockClient(SecretsManagerClient);
  beforeEach(() => {
    sm.reset();
    clearClients();
    clearSecrets();
  });
  afterEach(() => vi.unstubAllEnvs());

  it('reads the project and stage secret once, combining it with the options', async () => {
    vi.stubEnv('PROJECT', 'p');
    vi.stubEnv('STAGE', 'dev');
    sm.on(GetSecretValueCommand).resolves({ SecretString: encoded({ apiKey: 'k' }) });
    const opt = await getSecrets<{ apiKey: string }, { parallel: number }>({ parallel: 2 });
    expect(opt).toEqual({ parallel: 2, apiKey: 'k' });
    expect(await getSecrets()).toEqual({ apiKey: 'k' });
    expect(sm.commandCalls(GetSecretValueCommand).map((c) => c.args[0].input.SecretId)).toEqual(['p/dev']);
  });

  it('takes a secret id and decoder, and tries again after a failure', async () => {
    sm.on(GetSecretValueCommand).rejectsOnce(new Error('down')).resolves({ SecretString: 'a=1' });
    const options = { secretId: 's', decode: (s: string) => Object.fromEntries([s.split('=')]) };
    await expect(getSecrets(options)).rejects.toThrow('down');
    expect(await getSecrets(options)).toMatchObject({ a: '1' });
  });

  it('fails clearly when the secret has no string', async () => {
    sm.on(GetSecretValueCommand).resolves({});
    await expect(getSecrets({ secretId: 'bin' })).rejects.toThrow('Secret bin has no SecretString');
  });
});
