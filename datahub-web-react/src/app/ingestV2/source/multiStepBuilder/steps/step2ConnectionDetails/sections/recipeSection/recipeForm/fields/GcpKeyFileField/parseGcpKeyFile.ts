export interface GcpKey {
    clientEmail: string;
    clientId: string;
    privateKey: string;
    privateKeyId: string;
}

export type GcpKeyFileError = 'invalidFile' | 'notServiceAccount' | 'incompleteKey';

export type GcpKeyFileResult = { key: GcpKey } | { error: GcpKeyFileError };

export function parseGcpKeyFile(content: string): GcpKeyFileResult {
    let json: any;
    try {
        json = JSON.parse(content);
    } catch {
        return { error: 'invalidFile' };
    }
    if (!json || typeof json !== 'object') return { error: 'invalidFile' };
    // Google also hands out OAuth client files, which look similar but cannot be used here.
    if (json.type !== 'service_account') return { error: 'notServiceAccount' };

    const values = [json.client_email, json.client_id, json.private_key, json.private_key_id];
    if (!values.every((value) => typeof value === 'string' && value.trim())) return { error: 'incompleteKey' };
    // The key ID becomes part of the secret's name, which allows only these characters.
    if (!/^[a-zA-Z0-9_]{1,40}$/.test(json.private_key_id)) return { error: 'incompleteKey' };

    return {
        key: {
            clientEmail: json.client_email,
            clientId: json.client_id,
            privateKey: json.private_key,
            privateKeyId: json.private_key_id,
        },
    };
}
