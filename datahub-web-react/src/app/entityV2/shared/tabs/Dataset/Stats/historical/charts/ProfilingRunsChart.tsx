import { Button, Modal, Table, Text } from '@components';
import i18next from 'i18next';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { FULL_TABLE_PARTITION_KEYS } from '@app/entityV2/shared/tabs/Dataset/Stats/constants';
import ColumnStats from '@app/entityV2/shared/tabs/Dataset/Stats/snapshot/ColumnStats';
import TableStats from '@app/entityV2/shared/tabs/Dataset/Stats/snapshot/TableStats';
import { formatBytes, formatNumberWithoutAbbreviation } from '@app/sharedV2/formatNumber';

import { DatasetProfile } from '@types';

const ChartTableWrapper = styled.div`
    margin-top: 16px;
    width: 100%;
`;

const UnderlinedText = styled(Text)`
    color: ${(props) => props.theme.colors.text};
    text-decoration: underline;
`;

type Props = {
    profiles: Array<DatasetProfile>;
    areAllProfilesPartitioned: boolean;
};

const bytesFormatter = (bytes: number) => {
    const formattedBytes = formatBytes(bytes);
    const fullBytes = formatNumberWithoutAbbreviation(bytes);
    return i18next.t('entity.profile.stats:profilingRunsChart.bytesFormat', {
        number: formattedBytes.number,
        unit: formattedBytes.unit,
        fullBytes,
    });
};

export default function ProfilingRunsChart({ profiles, areAllProfilesPartitioned }: Props) {
    const { t } = useTranslation('entity.profile.stats');
    const [showModal, setShowModal] = useState(false);
    const [selectedProfileIndex, setSelectedProfileIndex] = useState(-1);

    const showProfileModal = (index: number) => {
        setSelectedProfileIndex(index);
        setShowModal(true);
    };

    const onClose = () => {
        setShowModal(false);
        setSelectedProfileIndex(-1);
    };

    const tableData = profiles.map((profile) => {
        const profileDate = new Date(profile.timestampMillis);
        return {
            timestamp: t('profilingRunsChart.timestampFormat', {
                date: profileDate.toLocaleDateString(),
                time: profileDate.toLocaleTimeString(),
            }),
            rowCount: profile.rowCount?.toString() || t('profilingRunsChart.unknown'),
            columnCount: profile.columnCount?.toString() || t('profilingRunsChart.unknown'),
            sizeInBytes: profile.sizeInBytes ? bytesFormatter(profile.sizeInBytes) : t('profilingRunsChart.unknown'),
            partition: profile.partitionSpec?.partition || '',
        };
    });

    const tableColumns = [
        {
            title: areAllProfilesPartitioned
                ? t('profilingRunsChart.partitionColumn')
                : t('profilingRunsChart.dateColumn'),
            key: 'Date',
            render: (record: (typeof tableData)[number], index: number) => {
                return (
                    <Button variant="text" color="gray" onClick={() => showProfileModal(index)}>
                        <UnderlinedText type="span">
                            {FULL_TABLE_PARTITION_KEYS.includes(record.partition) ? record.timestamp : record.partition}
                        </UnderlinedText>
                    </Button>
                );
            },
        },
        {
            title: t('profilingRunsChart.rowCountColumn'),
            key: 'Row Count',
            dataIndex: 'rowCount',
        },
        {
            title: t('profilingRunsChart.columnCountColumn'),
            key: 'Column Count',
            dataIndex: 'columnCount',
        },
        {
            title: t('profilingRunsChart.sizeColumn'),
            key: 'Size',
            dataIndex: 'sizeInBytes',
        },
    ];

    const selectedProfile = (selectedProfileIndex >= 0 && profiles[selectedProfileIndex]) || undefined;
    const profileModalTitle =
        selectedProfile &&
        t('profilingRunsChart.showingProfile', {
            date: new Date(selectedProfile?.timestampMillis).toLocaleDateString(),
            time: new Date(selectedProfile?.timestampMillis).toLocaleTimeString(),
        });

    return (
        <>
            {selectedProfile && (
                <Modal
                    buttons={[]}
                    width="100%"
                    title={profileModalTitle || t('profilingRunsChart.profileFallbackTitle')}
                    open={showModal}
                    onCancel={onClose}
                >
                    <TableStats
                        rowCount={selectedProfile.rowCount || -1}
                        columnCount={selectedProfile.columnCount || -1}
                    />
                    <ColumnStats columnStats={selectedProfile.fieldProfiles || []} />
                </Modal>
            )}
            <ChartTableWrapper>
                <Table columns={tableColumns} data={tableData} isScrollable maxHeight="440px" />
            </ChartTableWrapper>
        </>
    );
}
