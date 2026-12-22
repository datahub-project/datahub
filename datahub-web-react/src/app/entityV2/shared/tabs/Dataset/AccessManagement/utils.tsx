export function handleAccessRoles(externalRoles) {
    const accessRoles = new Array<any>();
    const access = externalRoles?.dataset?.access || externalRoles?.dataProduct?.access;
    if (access && access.roles && access.roles.length > 0) {
        access.roles.forEach((userRoles) => {
            const role = {
                name: userRoles?.role?.properties?.name || ' ',
                description: userRoles?.role?.properties?.description || ' ',
                accessType: userRoles?.role?.properties?.type || ' ',
                hasAccess: userRoles?.role?.isAssignedToMe,
                url: userRoles?.role?.properties?.requestUrl || undefined,
            };
            accessRoles.push(role);
        });
    }

    return accessRoles;
}
