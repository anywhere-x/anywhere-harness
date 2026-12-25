import { makeAdmissionFields, type V11AdmissionClockSample } from '../dist/v11.js';
declare const sample: V11AdmissionClockSample;
const suppliedHorizon: number = 10;
makeAdmissionFields(sample, suppliedHorizon);
makeAdmissionFields(sample, 300000);
makeAdmissionFields(sample);
