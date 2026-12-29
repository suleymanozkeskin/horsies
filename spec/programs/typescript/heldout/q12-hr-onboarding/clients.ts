export type AccountCreateResult =
  | { readonly kind: "CREATED"; readonly accountId: string }
  | { readonly kind: "DIRECTORY_UNAVAILABLE"; readonly detail: string };

export type EquipmentOrderResult =
  | { readonly kind: "SHIPPED"; readonly assetTag: string; readonly trackingNumber: string }
  | { readonly kind: "OUT_OF_STOCK"; readonly item: string; readonly vendorMessage: string }
  | { readonly kind: "BAD_ADDRESS"; readonly detail: string }
  | { readonly kind: "VENDOR_UNAVAILABLE"; readonly detail: string };

export interface DirectoryClient {
  createAccounts(
    hireId: string,
    fullName: string,
    email: string,
    department: string,
    idempotencyKey: string,
  ): Promise<AccountCreateResult>;
}

export interface EquipmentVendorClient {
  orderAndShip(
    hireId: string,
    laptopModel: string,
    shippingAddress: string,
    idempotencyKey: string,
  ): Promise<EquipmentOrderResult>;
}

export interface OnboardingMailClient {
  sendDayOneMail(
    email: string,
    fullName: string,
    accountId: string,
    equipmentNote: string,
    idempotencyKey: string,
  ): Promise<void>;
}
