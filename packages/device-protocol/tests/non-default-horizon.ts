import { makeAdmissionFields, type DeviceAdmissionClockSample } from '../dist/index.js';
declare const sample: DeviceAdmissionClockSample;
const suppliedHorizon: number = 10;
makeAdmissionFields(sample, suppliedHorizon);
makeAdmissionFields(sample, 300000);
makeAdmissionFields(sample);
