/** The reserved signal name that stores an end request. */
const END_REQUEST = 'perennial.end_request';

/** The name of a signal for a reader. */
export const signalLabel = (name: string): string => (name === END_REQUEST ? 'end request' : name);
