import { expect } from 'chai';
import { EventEmitter } from 'node:events';
import WebSocket from 'ws';
import { getConnectorObjects } from './lib/states';
import { OCPP_MESSAGE_TYPE } from './lib/ocpp-types';

class MockAdapter extends EventEmitter {
    public readonly config: Record<string, unknown>;
    public readonly log = {
        info: (): void => undefined,
        warn: (): void => undefined,
        error: (): void => undefined,
        debug: (): void => undefined,
        silly: (): void => undefined,
    };
    public readonly FORBIDDEN_CHARS = /[^-_a-zA-Z0-9.]/g;
    public readonly states = new Map<string, ioBroker.State>();
    public readonly objects = new Map<string, Record<string, unknown>>();

    public constructor(options: { config?: Record<string, unknown> } = {}) {
        super();
        this.config = {
            port: 46000 + Math.floor(Math.random() * 5000),
            authentication: false,
            username: '',
            password: '',
            stripLeadingSlash: true,
            secure: false,
            ...(options.config || {}),
        };
    }

    public subscribeStates(): void {
        // no-op
    }

    public getPortAsync(port: number): Promise<number> {
        return Promise.resolve(port);
    }

    public setStateAsync(id: string, val: ioBroker.StateValue, ack = false): Promise<void> {
        this.states.set(id, { val, ack, ts: Date.now(), lc: Date.now(), from: 'system.adapter.ocpp.0' });
        return Promise.resolve();
    }

    public getStateAsync(id: string): Promise<ioBroker.State | undefined> {
        return Promise.resolve(this.states.get(id));
    }

    public extendObjectAsync(id: string, obj: Record<string, unknown>): Promise<void> {
        const existing = this.objects.get(id) || {};
        this.objects.set(id, { ...existing, ...obj, _id: id });
        return Promise.resolve();
    }

    public getObjectAsync(id: string): Promise<Record<string, unknown> | undefined> {
        return Promise.resolve(this.objects.get(id));
    }

    public delObjectAsync(id: string): Promise<void> {
        this.objects.delete(id);
        return Promise.resolve();
    }

    public setTimeout(cb: (...args: unknown[]) => void, ms: number): NodeJS.Timeout {
        return global.setTimeout(cb, ms);
    }

    public clearTimeout(handle: NodeJS.Timeout | undefined): void {
        if (handle) {
            global.clearTimeout(handle);
        }
    }

    public setInterval(cb: (...args: unknown[]) => void, ms: number): NodeJS.Timeout {
        return global.setInterval(cb, ms);
    }

    public clearInterval(handle: NodeJS.Timeout | undefined): void {
        if (handle) {
            global.clearInterval(handle);
        }
    }
}

describe('Ocpp Adapter Handlers & States', () => {
    let originalLoad: (request: string, parent: NodeModule, isMain: boolean) => unknown;
    let createAdapter: (options?: Record<string, unknown>) => MockAdapter;
    let adapter: MockAdapter;

    before(() => {
        // eslint-disable-next-line @typescript-eslint/no-require-imports
        const mod = require('node:module') as {
            _load: (request: string, parent: NodeModule, isMain: boolean) => unknown;
        };
        originalLoad = mod._load;
        mod._load = function (request: string, parent: NodeModule, isMain: boolean): unknown {
            if (request === '@iobroker/adapter-core') {
                return { Adapter: MockAdapter };
            }
            return originalLoad.call(this, request, parent, isMain);
        };

        // Load main.ts with mocked @iobroker/adapter-core
        // eslint-disable-next-line @typescript-eslint/no-require-imports
        createAdapter = require('./main') as (options?: Record<string, unknown>) => MockAdapter;
    });

    after(() => {
        // eslint-disable-next-line @typescript-eslint/no-require-imports
        const mod = require('node:module') as {
            _load: (request: string, parent: NodeModule, isMain: boolean) => unknown;
        };
        mod._load = originalLoad;
    });

    afterEach(async () => {
        if (adapter) {
            await new Promise<void>(resolve => {
                adapter.emit('unload', () => resolve());
            });
        }
    });

    it('defines triggerMessage, currentTransactionConsumption, and unlockConnector appropriately by connectorId', () => {
        const mainIds = getConnectorObjects(0).map(o => o._id);
        expect(mainIds).to.include('triggerMessage');
        expect(mainIds).to.not.include('currentTransactionConsumption');
        expect(mainIds).to.not.include('unlockConnector');

        const conn1Ids = getConnectorObjects(1).map(o => o._id);
        expect(conn1Ids).to.include('triggerMessage');
        expect(conn1Ids).to.include('currentTransactionConsumption');
        expect(conn1Ids).to.include('unlockConnector');
        expect(conn1Ids).to.include('idTag');
    });

    it('handles BootNotification, StartTransaction, MeterValues consumption, StopTransaction, unlockConnector, and triggerMessage', async () => {
        adapter = createAdapter();
        adapter.emit('ready');

        const port = adapter.config.port as number;
        // Wait briefly for server.listen()
        await new Promise(resolve => global.setTimeout(resolve, 50));

        const ws = new WebSocket(`ws://127.0.0.1:${port}/http://192.168.178.80:9220/EVB-P123456`, ['ocpp1.6']);
        await new Promise<void>((resolve, reject) => {
            ws.once('open', () => resolve());
            ws.once('error', reject);
        });

        const sendCall = (
            msgId: string,
            action: string,
            payload: Record<string, unknown>,
        ): Promise<Record<string, unknown>> =>
            new Promise(resolve => {
                const onMsg = (data: WebSocket.Data): void => {
                    const frame = JSON.parse(data.toString()) as [number, string, Record<string, unknown>];
                    if (frame[0] === OCPP_MESSAGE_TYPE.CALLRESULT && frame[1] === msgId) {
                        ws.off('message', onMsg);
                        resolve(frame[2]);
                    }
                };
                ws.on('message', onMsg);
                ws.send(JSON.stringify([OCPP_MESSAGE_TYPE.CALL, msgId, action, payload]));
            });

        // Auto-respond to server-initiated CALLs (GetConfiguration, TriggerMessage, UnlockConnector)
        const serverCalls: Array<{ action: string; payload: Record<string, unknown> }> = [];
        ws.on('message', (data: WebSocket.Data) => {
            const frame = JSON.parse(data.toString()) as [number, string, string, Record<string, unknown>];
            if (frame[0] !== OCPP_MESSAGE_TYPE.CALL) {
                return;
            }
            const [, msgId, action, payload] = frame;
            serverCalls.push({ action, payload });

            if (action === 'GetConfiguration') {
                ws.send(
                    JSON.stringify([
                        OCPP_MESSAGE_TYPE.CALLRESULT,
                        msgId,
                        {
                            configurationKey: [
                                {
                                    key: 'SupportedFeatureProfiles',
                                    readonly: true,
                                    value: 'Core,SmartCharging,RemoteTrigger',
                                },
                            ],
                        },
                    ]),
                );
            } else if (action === 'UnlockConnector') {
                ws.send(JSON.stringify([OCPP_MESSAGE_TYPE.CALLRESULT, msgId, { status: 'Unlocked' }]));
            } else {
                ws.send(JSON.stringify([OCPP_MESSAGE_TYPE.CALLRESULT, msgId, { status: 'Accepted' }]));
            }
        });

        // 1. BootNotification -> clean device name & info.connection
        const bootRes = await sendCall('b1', 'BootNotification', {
            chargePointVendor: 'EVBox',
            chargePointModel: 'Elvi',
        });
        expect(bootRes.status).to.equal('Accepted');
        expect((adapter.objects.get('EVB-P123456')?.common as { name: string })?.name).to.equal('EVB-P123456');
        expect(adapter.states.get('info.connection')?.val).to.equal('EVB-P123456');

        // 2. StartTransaction
        const startRes = await sendCall('s1', 'StartTransaction', {
            connectorId: 1,
            idTag: 'TAG-001',
            meterStart: 1000,
            timestamp: '2026-12-30T15:00:00.000Z',
        });
        const txId = startRes.transactionId as number;
        expect(txId).to.be.a('number');
        expect(adapter.states.get('EVB-P123456.1.idTag')?.val).to.equal('TAG-001');
        expect(adapter.states.get('EVB-P123456.1.currentTransactionConsumption')?.val).to.equal(0);

        // 3. MeterValues during active transaction -> live currentTransactionConsumption
        await sendCall('m1', 'MeterValues', {
            connectorId: 1,
            transactionId: txId,
            meterValue: [
                {
                    timestamp: '2026-12-30T15:05:00.000Z',
                    sampledValue: [{ value: '1450', measurand: 'Energy.Active.Import.Register', unit: 'Wh' }],
                },
            ],
        });
        expect(adapter.states.get('EVB-P123456.1.currentTransactionConsumption')?.val).to.equal(450);

        // 4. StopTransaction -> lastTransactionConsumption & reset currentTransactionConsumption
        await sendCall('st1', 'StopTransaction', {
            transactionId: txId,
            meterStop: 1750,
            timestamp: '2026-12-30T15:10:00.000Z',
        });
        expect(adapter.states.get('EVB-P123456.1.lastTransactionConsumption')?.val).to.equal(750);
        expect(adapter.states.get('EVB-P123456.1.currentTransactionConsumption')?.val).to.equal(0);
        expect(adapter.states.get('EVB-P123456.1.transactionActive')?.val).to.equal(false);

        // 5. StateChange: unlockConnector
        adapter.emit('stateChange', 'ocpp.0.EVB-P123456.1.unlockConnector', { val: true, ack: false });
        await new Promise(resolve => global.setTimeout(resolve, 40));
        expect(serverCalls.some(c => c.action === 'UnlockConnector' && c.payload.connectorId === 1)).to.equal(true);
        expect(adapter.states.get('EVB-P123456.1.unlockConnector')?.ack).to.equal(true);

        // 6. StateChange: triggerMessage
        adapter.emit('stateChange', 'ocpp.0.EVB-P123456.1.triggerMessage', { val: 'MeterValues', ack: false });
        await new Promise(resolve => global.setTimeout(resolve, 40));
        expect(
            serverCalls.some(
                c =>
                    c.action === 'TriggerMessage' &&
                    c.payload.requestedMessage === 'MeterValues' &&
                    c.payload.connectorId === 1,
            ),
        ).to.equal(true);
        expect(adapter.states.get('EVB-P123456.1.triggerMessage')?.val).to.equal('MeterValues');

        ws.on('error', () => {
            // ignore
        });
        ws.close();
    });
});
